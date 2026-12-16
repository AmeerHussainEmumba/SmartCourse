package course

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// UpsertInstructorMirror records (or updates) one user's display name,
// fed by identity.user_registered and identity.user_profile_updated
// (consumer.go). eventID (the event's ordering number from the writer's event_seq,
// relay.DecodedEvent.Seq) guards against those two events
// being processed out of order for the same user — same
// mechanism and same reason as analytics.UpsertUserRoleMirror.
func UpsertInstructorMirror(ctx context.Context, tx *gorm.DB, userID uuid.UUID, fullName string, eventID int64) error {
	return tx.WithContext(ctx).Exec(`
		INSERT INTO instructor_mirror (user_id, full_name, last_event_id, updated_at) VALUES (?, ?, ?, now())
		ON CONFLICT (user_id) DO UPDATE SET
			full_name = EXCLUDED.full_name,
			last_event_id = EXCLUDED.last_event_id,
			updated_at = EXCLUDED.updated_at
		WHERE EXCLUDED.last_event_id > instructor_mirror.last_event_id
	`, userID, fullName, eventID).Error
}

// --- courses ---------------------------------------------------------------

func (r *Repository) CreateCourse(ctx context.Context, c *domain.Course) error {
	return r.db.WithContext(ctx).Create(c).Error
}

func (r *Repository) GetCourseByID(ctx context.Context, id uuid.UUID) (*domain.Course, error) {
	var c domain.Course
	err := r.db.WithContext(ctx).Where("id = ?", id).First(&c).Error
	if err != nil {
		return nil, wrapNotFound(err)
	}
	return &c, nil
}

// GetCourseForUpdate loads the course row under a row lock; it must be
// called on a transaction-scoped repository (WithTx).
func (r *Repository) GetCourseForUpdate(ctx context.Context, id uuid.UUID) (*domain.Course, error) {
	var c domain.Course
	err := r.db.WithContext(ctx).Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", id).First(&c).Error
	if err != nil {
		return nil, wrapNotFound(err)
	}
	return &c, nil
}

// CountLessons counts the lessons of one version.
func (r *Repository) CountLessons(ctx context.Context, versionID uuid.UUID) (int64, error) {
	var n int64
	err := r.db.WithContext(ctx).Raw(`
		SELECT count(*) FROM lessons l JOIN modules m ON m.id = l.module_id
		WHERE m.course_version_id = ?`, versionID).Row().Scan(&n)
	return n, err
}

func (r *Repository) GetCourseBySlug(ctx context.Context, slug string) (*domain.Course, error) {
	var c domain.Course
	err := r.db.WithContext(ctx).Where("slug = ?", slug).First(&c).Error
	if err != nil {
		return nil, wrapNotFound(err)
	}
	return &c, nil
}

// ArchiveCourse sets archived_at rather than deleting the row (RFC's
// documented soft-delete design) — enrollment and progress history for
// students who took the course must survive, and ListCatalogue /
// enrollment.Enroll both already gate on archived_at IS NULL, so archiving
// takes effect everywhere that matters without a schema change.
func (r *Repository) ArchiveCourse(ctx context.Context, id uuid.UUID) error {
	return r.db.WithContext(ctx).Model(&domain.Course{}).Where("id = ?", id).
		Update("archived_at", time.Now().UTC()).Error
}

func (r *Repository) SetDraftVersion(ctx context.Context, courseID, versionID uuid.UUID) error {
	return r.db.WithContext(ctx).Model(&domain.Course{}).Where("id = ?", courseID).
		Update("draft_version_id", versionID).Error
}

// PromoteVersion is what makes a publish visible (ADR-0010) — swap
// published_version_id, mark the old version superseded, clear
// draft_version_id. It does NOT open its own transaction (unlike this
// file's other multi-step operations): it's called via r.WithTx from
// Service.PromoteAndPublish, in the same transaction as the
// course.course_published event's description (its ordering number and payload), so promotion and the event that
// announces it either both happen or neither does (M1 ran these as two
// separate transactions — a gap closed when this became a Temporal
// activity, which must be atomic to retry safely; see ADR-0025).
// Everything before this call operates on the draft only; nothing a
// student can observe changes until this commits.
func (r *Repository) PromoteVersion(ctx context.Context, courseID, newVersionID uuid.UUID, oldVersionID *uuid.UUID) error {
	if err := r.db.WithContext(ctx).Model(&domain.Course{}).Where("id = ?", courseID).
		Updates(map[string]any{
			"published_version_id": newVersionID,
			"draft_version_id":     nil,
			"updated_at":           time.Now().UTC(),
		}).Error; err != nil {
		return err
	}
	if err := r.db.WithContext(ctx).Model(&domain.CourseVersion{}).Where("id = ?", newVersionID).
		Updates(map[string]any{"state": domain.StateReady, "published_at": time.Now().UTC()}).Error; err != nil {
		return err
	}
	if oldVersionID != nil {
		if err := r.db.WithContext(ctx).Model(&domain.CourseVersion{}).Where("id = ?", *oldVersionID).
			Update("state", domain.StateSuperseded).Error; err != nil {
			return err
		}
	}
	return nil
}

// GetInstructorName reads instructor_mirror the same way ListCatalogue's
// LEFT JOIN does — a miss (mirror not caught up yet, ADR-0024) returns ""
// rather than an error, same tradeoff ListCatalogue makes and for the same
// reason: an instructor's own very first publish racing their own
// just-registered event shouldn't fail the publish.
func (r *Repository) GetInstructorName(ctx context.Context, userID uuid.UUID) (string, error) {
	var name string
	err := r.db.WithContext(ctx).Raw(`SELECT full_name FROM instructor_mirror WHERE user_id = ?`, userID).Row().Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return name, err
}
