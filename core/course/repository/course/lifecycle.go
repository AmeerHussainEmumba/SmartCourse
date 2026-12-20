package course

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// ClaimLifecycle sets courses.lifecycle_workflow_id if it is empty; ok is false
// when a run holds it. Call it with the course row locked.
func (r *Repository) ClaimLifecycle(ctx context.Context, courseID uuid.UUID, workflowID string) (ok bool, err error) {
	res := r.q(ctx).Exec(`UPDATE courses SET lifecycle_workflow_id = ?, updated_at = now() WHERE id = ? AND lifecycle_workflow_id IS NULL`, workflowID, courseID)
	return res.RowsAffected == 1, res.Error
}

// EndLifecycle clears lifecycle_workflow_id, only while workflowID holds it.
func (r *Repository) EndLifecycle(ctx context.Context, courseID uuid.UUID, workflowID string) error {
	return r.q(ctx).Exec(`UPDATE courses SET lifecycle_workflow_id = NULL, updated_at = now() WHERE id = ? AND lifecycle_workflow_id = ?`, courseID, workflowID).Error
}

// SetArchived sets or clears archived_at. cause is archive_cause when
// archiving ("" stores NULL); unarchiving always clears it.
func (r *Repository) SetArchived(ctx context.Context, courseID uuid.UUID, archived bool, cause string) error {
	if archived {
		return r.q(ctx).Exec(`UPDATE courses SET archived_at = clock_timestamp(), archive_cause = NULLIF(?, ''), updated_at = now() WHERE id = ?`, cause, courseID).Error
	}
	return r.q(ctx).Exec(`UPDATE courses SET archived_at = NULL, archive_cause = NULL, updated_at = now() WHERE id = ?`, courseID).Error
}

// IsPrerequisite reports whether another course lists courseID as a
// prerequisite.
func (r *Repository) IsPrerequisite(ctx context.Context, courseID uuid.UUID) (bool, error) {
	var ok bool
	err := r.q(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM course_prerequisites WHERE prerequisite_id = ?)`, courseID).Scan(&ok).Error
	return ok, err
}

// DeleteCourse deletes the course row; versions, modules, lessons and its own
// prerequisite rows go with it (enrollments must be gone already).
func (r *Repository) DeleteCourse(ctx context.Context, courseID uuid.UUID) error {
	return r.q(ctx).Exec(`DELETE FROM courses WHERE id = ?`, courseID).Error
}

// StaleLifecycle is a course whose lifecycle run was claimed a while ago.
type StaleLifecycle struct {
	CourseID   uuid.UUID
	WorkflowID string
}

// StaleLifecycles lists courses whose lifecycle_workflow_id is set and whose
// row was last written more than olderThan ago. The claim and the archive step
// write the row; the withdraw and delete batches do not (they write
// enrollments), so a long run still going is listed too, and the restart job's
// start of its id joins it (no second run).
func (r *Repository) StaleLifecycles(ctx context.Context, olderThan time.Duration, limit int) ([]StaleLifecycle, error) {
	rows, err := r.q(ctx).Raw(`SELECT id, lifecycle_workflow_id FROM courses
		WHERE lifecycle_workflow_id IS NOT NULL AND updated_at < now() - make_interval(secs => ?)
		ORDER BY updated_at LIMIT ?`, olderThan.Seconds(), limit).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []StaleLifecycle
	for rows.Next() {
		var s StaleLifecycle
		if err := rows.Scan(&s.CourseID, &s.WorkflowID); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ReferencedAssets returns which of keys some lesson (live or draft) names.
func (r *Repository) ReferencedAssets(ctx context.Context, keys []string) (map[string]bool, error) {
	out := map[string]bool{}
	if len(keys) == 0 {
		return out, nil
	}
	var found []string
	if err := r.q(ctx).Raw(`SELECT DISTINCT asset_key FROM lessons WHERE asset_key IN ?`, keys).Scan(&found).Error; err != nil {
		return nil, err
	}
	for _, k := range found {
		out[k] = true
	}
	return out, nil
}

// LiveCoursesOf lists the instructor's published, unarchived courses, by id.
func (r *Repository) LiveCoursesOf(ctx context.Context, instructorID uuid.UUID) ([]uuid.UUID, error) {
	return r.courseIDs(ctx, `SELECT id FROM courses WHERE instructor_id = ? AND first_published_at IS NOT NULL AND archived_at IS NULL ORDER BY id`, instructorID)
}

// courseIDs runs a query that selects course ids.
func (r *Repository) courseIDs(ctx context.Context, query string, args ...any) ([]uuid.UUID, error) {
	rows, err := r.q(ctx).Raw(query, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// DemotionArchivedOf lists the instructor's courses a demotion archived
// (archive_cause demoted) or holds (a demotion's archive run, whose first step
// may not have archived the course yet), in id order (the order they are
// locked in).
func (r *Repository) DemotionArchivedOf(ctx context.Context, instructorID uuid.UUID) ([]uuid.UUID, error) {
	return r.courseIDs(ctx, `SELECT id FROM courses WHERE instructor_id = ?
		AND (archive_cause = 'demoted' OR lifecycle_workflow_id LIKE 'archive-' || id::text || '-demoted-%') ORDER BY id`, instructorID)
}
