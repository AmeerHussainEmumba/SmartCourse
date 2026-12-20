// Package course stores courses, their live and draft versions, modules,
// lessons and prerequisites. Every query is plain SQL on the connection or
// transaction given; the services decide where transactions begin and end. A
// lock is always taken by a statement of its own, and the row is read after it.
package course

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// ErrNotFound is a missing row.
var ErrNotFound = errors.New("course: not found")

// ErrConflict is a unique key that is already taken.
var ErrConflict = errors.New("course: conflict")

// Repository reads and writes the course tables.
type Repository struct{ db *gorm.DB }

// New returns a Repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// WithTx returns a Repository on tx.
func (r *Repository) WithTx(tx *gorm.DB) *Repository { return &Repository{db: tx} }

// DB is the connection.
func (r *Repository) DB() *gorm.DB { return r.db }

func (r *Repository) q(ctx context.Context) *gorm.DB { return r.db.WithContext(ctx) }

// ---- courses ----

const courseColumns = `id, instructor_id, slug, category_id, enrollment_limit, enrollment_open, archived_at,
	archive_cause, lifecycle_workflow_id, first_published_at, created_at, updated_at`

func scanCourse(row interface{ Scan(...any) error }) (domain.Course, error) {
	var c domain.Course
	err := row.Scan(&c.ID, &c.InstructorID, &c.Slug, &c.CategoryID, &c.EnrollmentLimit, &c.EnrollmentOpen, &c.ArchivedAt,
		&c.ArchiveCause, &c.LifecycleWorkflowID, &c.FirstPublishedAt, &c.CreatedAt, &c.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Course{}, ErrNotFound
	}
	return c, err
}

// InsertCourse adds a course. A taken slug is ErrConflict.
func (r *Repository) InsertCourse(ctx context.Context, c domain.Course) error {
	res := r.q(ctx).Exec(`INSERT INTO courses (id, instructor_id, slug, category_id, enrollment_limit, enrollment_open)
		VALUES (?, ?, ?, ?, ?, true) ON CONFLICT (slug) DO NOTHING`, c.ID, c.InstructorID, c.Slug, c.CategoryID, c.EnrollmentLimit)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrConflict
	}
	return nil
}

// Course reads a course.
func (r *Repository) Course(ctx context.Context, id uuid.UUID) (domain.Course, error) {
	return scanCourse(r.q(ctx).Raw(`SELECT `+courseColumns+` FROM courses WHERE id = ?`, id).Row())
}

// CourseBySlug reads a course by its address.
func (r *Repository) CourseBySlug(ctx context.Context, slug string) (domain.Course, error) {
	return scanCourse(r.q(ctx).Raw(`SELECT `+courseColumns+` FROM courses WHERE slug = ?`, slug).Row())
}

// LockCourse locks the course row (FOR UPDATE) and reads it.
func (r *Repository) LockCourse(ctx context.Context, id uuid.UUID) (domain.Course, error) {
	var one int
	if err := r.q(ctx).Raw(`SELECT 1 FROM courses WHERE id = ? FOR UPDATE`, id).Row().Scan(&one); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Course{}, ErrNotFound
		}
		return domain.Course{}, err
	}
	return r.Course(ctx, id)
}

// UpdateSettings sets the category and the seat limit (they apply at once,
// without a publish).
func (r *Repository) UpdateSettings(ctx context.Context, id, categoryID uuid.UUID, limit *int) error {
	return r.q(ctx).Exec(`UPDATE courses SET category_id = ?, enrollment_limit = ?, updated_at = now() WHERE id = ?`, categoryID, limit, id).Error
}

// ---- versions ----

const versionColumns = `id, course_id, slot, title, description, level, publish_started_at, publish_error, workflow_id, created_at, updated_at`

func scanVersion(row interface{ Scan(...any) error }) (domain.Version, error) {
	var v domain.Version
	err := row.Scan(&v.ID, &v.CourseID, &v.Slot, &v.Title, &v.Description, &v.Level, &v.PublishStartedAt, &v.PublishError, &v.WorkflowID, &v.CreatedAt, &v.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Version{}, ErrNotFound
	}
	return v, err
}

// InsertVersion adds a version. A second version in one slot is ErrConflict.
func (r *Repository) InsertVersion(ctx context.Context, v domain.Version) error {
	res := r.q(ctx).Exec(`INSERT INTO course_versions (id, course_id, slot, title, description, level)
		VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (course_id, slot) DO NOTHING`, v.ID, v.CourseID, string(v.Slot), v.Title, v.Description, string(v.Level))
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrConflict
	}
	return nil
}

// Version reads the course's version in slot.
func (r *Repository) Version(ctx context.Context, courseID uuid.UUID, slot domain.Slot) (domain.Version, error) {
	return scanVersion(r.q(ctx).Raw(`SELECT `+versionColumns+` FROM course_versions WHERE course_id = ? AND slot = ?`, courseID, string(slot)).Row())
}

// VersionByID reads a version by its id.
func (r *Repository) VersionByID(ctx context.Context, id uuid.UUID) (domain.Version, error) {
	return scanVersion(r.q(ctx).Raw(`SELECT `+versionColumns+` FROM course_versions WHERE id = ?`, id).Row())
}

// LockDraft locks the course's draft row (FOR UPDATE) and reads it.
func (r *Repository) LockDraft(ctx context.Context, courseID uuid.UUID) (domain.Version, error) {
	var one int
	if err := r.q(ctx).Raw(`SELECT 1 FROM course_versions WHERE course_id = ? AND slot = 'draft' FOR UPDATE`, courseID).Row().Scan(&one); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Version{}, ErrNotFound
		}
		return domain.Version{}, err
	}
	return r.Version(ctx, courseID, domain.SlotDraft)
}

// UpdateDraftMeta sets the draft's title, description and level.
func (r *Repository) UpdateDraftMeta(ctx context.Context, versionID uuid.UUID, title, description string, level domain.Level) error {
	return r.q(ctx).Exec(`UPDATE course_versions SET title = ?, description = ?, level = ?, updated_at = now() WHERE id = ?`,
		title, description, string(level), versionID).Error
}

// CopyVersion copies modules and lessons of from into to with new ids and the
// same module_key and lesson_key (a draft made from the live version).
func (r *Repository) CopyVersion(ctx context.Context, from, to uuid.UUID) error {
	// gen_random_uuid gives v4 ids here; ids only need to be unique. The new
	// modules are matched to the old ones by module_key (unique per version).
	if err := r.q(ctx).Exec(`INSERT INTO modules (id, version_id, module_key, position, title)
		SELECT gen_random_uuid(), ?, module_key, position, title FROM modules WHERE version_id = ?`, to, from).Error; err != nil {
		return err
	}
	return r.q(ctx).Exec(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type, content, asset_key)
		SELECT gen_random_uuid(), nm.id, ?, l.lesson_key, l.position, l.title, l.content_type, l.content, l.asset_key
		  FROM lessons l
		  JOIN modules om ON om.id = l.module_id
		  JOIN modules nm ON nm.version_id = ? AND nm.module_key = om.module_key
		 WHERE l.version_id = ?`, to, to, from).Error
}

// ---- modules ----

// ModuleRef is a module with the course and version it belongs to.
type ModuleRef struct {
	domain.Module
	CourseID uuid.UUID
	Slot     domain.Slot
}

// Module reads a module and where it belongs.
func (r *Repository) Module(ctx context.Context, id uuid.UUID) (ModuleRef, error) {
	var m ModuleRef
	err := r.q(ctx).Raw(`SELECT m.id, m.version_id, m.module_key, m.position, m.title, v.course_id, v.slot
		FROM modules m JOIN course_versions v ON v.id = m.version_id WHERE m.id = ?`, id).Row().
		Scan(&m.ID, &m.VersionID, &m.ModuleKey, &m.Position, &m.Title, &m.CourseID, &m.Slot)
	if errors.Is(err, sql.ErrNoRows) {
		return ModuleRef{}, ErrNotFound
	}
	return m, err
}

// CountModules counts a version's modules.
func (r *Repository) CountModules(ctx context.Context, versionID uuid.UUID) (int, error) {
	var n int
	err := r.q(ctx).Raw(`SELECT count(*) FROM modules WHERE version_id = ?`, versionID).Scan(&n).Error
	return n, err
}

// deferPositions lets a statement move several rows' positions at once (the
// position unique keys are DEFERRABLE).
func (r *Repository) deferPositions(ctx context.Context) error {
	// Only the position uniques: a move parks the moving row on its old
	// position while the others shift, so they are checked at commit.
	return r.q(ctx).Exec(`SET CONSTRAINTS modules_position_key, lessons_position_key DEFERRED`).Error
}

// InsertModule adds m at m.Position, moving the modules from there on down one.
func (r *Repository) InsertModule(ctx context.Context, m domain.Module) error {
	if err := r.deferPositions(ctx); err != nil {
		return err
	}
	if err := r.q(ctx).Exec(`UPDATE modules SET position = position + 1 WHERE version_id = ? AND position >= ?`, m.VersionID, m.Position).Error; err != nil {
		return err
	}
	return r.q(ctx).Exec(`INSERT INTO modules (id, version_id, module_key, position, title) VALUES (?, ?, ?, ?, ?)`,
		m.ID, m.VersionID, m.ModuleKey, m.Position, m.Title).Error
}

// MoveModule moves a module from position from to position to.
func (r *Repository) MoveModule(ctx context.Context, m domain.Module, to int) error {
	if to == m.Position {
		return nil
	}
	if err := r.deferPositions(ctx); err != nil {
		return err
	}
	if to > m.Position {
		if err := r.q(ctx).Exec(`UPDATE modules SET position = position - 1 WHERE version_id = ? AND position > ? AND position <= ?`, m.VersionID, m.Position, to).Error; err != nil {
			return err
		}
	} else if err := r.q(ctx).Exec(`UPDATE modules SET position = position + 1 WHERE version_id = ? AND position >= ? AND position < ?`, m.VersionID, to, m.Position).Error; err != nil {
		return err
	}
	return r.q(ctx).Exec(`UPDATE modules SET position = ? WHERE id = ?`, to, m.ID).Error
}

// RenameModule sets a module's title.
func (r *Repository) RenameModule(ctx context.Context, id uuid.UUID, title string) error {
	return r.q(ctx).Exec(`UPDATE modules SET title = ? WHERE id = ?`, title, id).Error
}

// DeleteModule deletes a module (and its lessons) and closes the gap.
func (r *Repository) DeleteModule(ctx context.Context, m domain.Module) error {
	if err := r.deferPositions(ctx); err != nil {
		return err
	}
	if err := r.q(ctx).Exec(`DELETE FROM modules WHERE id = ?`, m.ID).Error; err != nil {
		return err
	}
	return r.q(ctx).Exec(`UPDATE modules SET position = position - 1 WHERE version_id = ? AND position > ?`, m.VersionID, m.Position).Error
}

// ---- lessons ----

// LessonRef is a lesson with the course and version it belongs to.
type LessonRef struct {
	domain.Lesson
	CourseID uuid.UUID
	Slot     domain.Slot
}

const lessonColumns = `l.id, l.module_id, l.version_id, l.lesson_key, l.position, l.title, l.content_type, l.content, l.asset_key`

func scanLesson(row interface{ Scan(...any) error }, extra ...any) (domain.Lesson, error) {
	var l domain.Lesson
	var content []byte
	dst := append([]any{&l.ID, &l.ModuleID, &l.VersionID, &l.LessonKey, &l.Position, &l.Title, &l.ContentType, &content, &l.AssetKey}, extra...)
	if err := row.Scan(dst...); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.Lesson{}, ErrNotFound
		}
		return domain.Lesson{}, err
	}
	l.Content = json.RawMessage(content)
	return l, nil
}

// Lesson reads a lesson and where it belongs.
func (r *Repository) Lesson(ctx context.Context, id uuid.UUID) (LessonRef, error) {
	var ref LessonRef
	l, err := scanLesson(r.q(ctx).Raw(`SELECT `+lessonColumns+`, v.course_id, v.slot FROM lessons l
		JOIN course_versions v ON v.id = l.version_id WHERE l.id = ?`, id).Row(), &ref.CourseID, &ref.Slot)
	if err != nil {
		return LessonRef{}, err
	}
	ref.Lesson = l
	return ref, nil
}

// CountLessons counts a module's lessons.
func (r *Repository) CountLessons(ctx context.Context, moduleID uuid.UUID) (int, error) {
	var n int
	err := r.q(ctx).Raw(`SELECT count(*) FROM lessons WHERE module_id = ?`, moduleID).Scan(&n).Error
	return n, err
}

// InsertLesson adds l at l.Position in its module, moving the rest down one.
func (r *Repository) InsertLesson(ctx context.Context, l domain.Lesson) error {
	if err := r.deferPositions(ctx); err != nil {
		return err
	}
	if err := r.q(ctx).Exec(`UPDATE lessons SET position = position + 1 WHERE module_id = ? AND position >= ?`, l.ModuleID, l.Position).Error; err != nil {
		return err
	}
	content := l.Content
	if len(content) == 0 {
		content = json.RawMessage(`{}`)
	}
	return r.q(ctx).Exec(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type, content, asset_key)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, l.ID, l.ModuleID, l.VersionID, l.LessonKey, l.Position, l.Title, string(l.ContentType), []byte(content), l.AssetKey).Error
}

// UpdateLessonFields sets a lesson's title, type, content and asset key.
func (r *Repository) UpdateLessonFields(ctx context.Context, l domain.Lesson) error {
	return r.q(ctx).Exec(`UPDATE lessons SET title = ?, content_type = ?, content = ?, asset_key = ? WHERE id = ?`,
		l.Title, string(l.ContentType), []byte(l.Content), l.AssetKey, l.ID).Error
}

// MoveLesson moves a lesson to position to of module toModule (the same module
// or another of the same version). Its lesson_key does not change.
func (r *Repository) MoveLesson(ctx context.Context, l domain.Lesson, toModule uuid.UUID, to int) error {
	if toModule == l.ModuleID && to == l.Position {
		return nil
	}
	if err := r.deferPositions(ctx); err != nil {
		return err
	}
	if err := r.q(ctx).Exec(`UPDATE lessons SET position = position - 1 WHERE module_id = ? AND position > ?`, l.ModuleID, l.Position).Error; err != nil {
		return err
	}
	if err := r.q(ctx).Exec(`UPDATE lessons SET position = position + 1 WHERE module_id = ? AND position >= ? AND id <> ?`, toModule, to, l.ID).Error; err != nil {
		return err
	}
	return r.q(ctx).Exec(`UPDATE lessons SET module_id = ?, position = ? WHERE id = ?`, toModule, to, l.ID).Error
}

// DeleteLesson deletes a lesson and closes the gap.
func (r *Repository) DeleteLesson(ctx context.Context, l domain.Lesson) error {
	if err := r.deferPositions(ctx); err != nil {
		return err
	}
	if err := r.q(ctx).Exec(`DELETE FROM lessons WHERE id = ?`, l.ID).Error; err != nil {
		return err
	}
	return r.q(ctx).Exec(`UPDATE lessons SET position = position - 1 WHERE module_id = ? AND position > ?`, l.ModuleID, l.Position).Error
}

// Outline reads a version's modules and lessons, in order.
func (r *Repository) Outline(ctx context.Context, v domain.Version) (domain.Outline, error) {
	out := domain.Outline{Version: v}
	rows, err := r.q(ctx).Raw(`SELECT id, version_id, module_key, position, title FROM modules WHERE version_id = ? ORDER BY position`, v.ID).Rows()
	if err != nil {
		return out, err
	}
	index := map[uuid.UUID]int{}
	for rows.Next() {
		var m domain.Module
		if err := rows.Scan(&m.ID, &m.VersionID, &m.ModuleKey, &m.Position, &m.Title); err != nil {
			_ = rows.Close()
			return out, err
		}
		index[m.ID] = len(out.Modules)
		out.Modules = append(out.Modules, domain.OutlineModule{Module: m})
	}
	_ = rows.Close()
	lrows, err := r.q(ctx).Raw(`SELECT `+lessonColumns+` FROM lessons l WHERE l.version_id = ? ORDER BY l.module_id, l.position`, v.ID).Rows()
	if err != nil {
		return out, err
	}
	defer func() { _ = lrows.Close() }()
	for lrows.Next() {
		l, err := scanLesson(lrows)
		if err != nil {
			return out, err
		}
		if i, ok := index[l.ModuleID]; ok {
			out.Modules[i].Lessons = append(out.Modules[i].Lessons, l)
		}
	}
	return out, lrows.Err()
}

// ---- prerequisites ----

// AddPrerequisite records that prereq must be completed before course. An
// existing pair is ErrConflict.
func (r *Repository) AddPrerequisite(ctx context.Context, course, prereq uuid.UUID) error {
	res := r.q(ctx).Exec(`INSERT INTO course_prerequisites (course_id, prerequisite_id) VALUES (?, ?) ON CONFLICT DO NOTHING`, course, prereq)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrConflict
	}
	return nil
}

// RemovePrerequisite removes the pair; a missing pair is ErrNotFound.
func (r *Repository) RemovePrerequisite(ctx context.Context, course, prereq uuid.UUID) error {
	res := r.q(ctx).Exec(`DELETE FROM course_prerequisites WHERE course_id = ? AND prerequisite_id = ?`, course, prereq)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

// Requires reports whether from requires target, directly or through other
// prerequisites (adding target -> from would then close a cycle).
func (r *Repository) Requires(ctx context.Context, from, target uuid.UUID) (bool, error) {
	var n int
	err := r.q(ctx).Raw(`WITH RECURSIVE reach(id) AS (
			SELECT prerequisite_id FROM course_prerequisites WHERE course_id = ?
			UNION
			SELECT p.prerequisite_id FROM course_prerequisites p JOIN reach ON p.course_id = reach.id
		) SELECT count(*) FROM reach WHERE id = ?`, from, target).Scan(&n).Error
	return n > 0, err
}

// Prerequisites lists a course's prerequisites.
func (r *Repository) Prerequisites(ctx context.Context, course uuid.UUID) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	err := r.q(ctx).Raw(`SELECT prerequisite_id FROM course_prerequisites WHERE course_id = ? ORDER BY prerequisite_id`, course).Scan(&ids).Error
	return ids, err
}

// TakePrerequisiteGraphLock takes the exclusive advisory lock of the whole
// prerequisite graph (first in the lock order, before any course lock).
func (r *Repository) TakePrerequisiteGraphLock(ctx context.Context) error {
	return r.q(ctx).Exec(`SELECT pg_advisory_xact_lock(hashtextextended('course-prerequisite-graph', 0))`).Error
}

// TakeCourseAdvisoryLock takes the course's advisory lock: shared by enroll and
// lesson completions, exclusive by archive and Promote. Prerequisite changes
// take it shared, so they cannot interleave with an archive.
func (r *Repository) TakeCourseAdvisoryLock(ctx context.Context, course uuid.UUID, exclusive bool) error {
	fn := "pg_advisory_xact_lock_shared"
	if exclusive {
		fn = "pg_advisory_xact_lock"
	}
	return r.q(ctx).Exec(`SELECT `+fn+`(hashtextextended('course:' || ?::text, 0))`, course).Error
}

// IsUnique reports whether err is a unique violation.
func IsUnique(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505"
}

// IsForeignKey reports whether err is a foreign-key violation.
func IsForeignKey(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23503"
}

// IsBadInput reports whether err is a CHECK violation (23514) or a data
// exception (class 22: a NUL, bytes that are not UTF-8, a bad JSON escape):
// the statement was refused because of the values it was given.
func IsBadInput(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && (pg.Code == "23514" || strings.HasPrefix(pg.Code, "22"))
}

// Now is the database's clock, for code that must agree with now() in SQL.
func (r *Repository) Now(ctx context.Context) (time.Time, error) {
	var t time.Time
	err := r.q(ctx).Raw(`SELECT now()`).Scan(&t).Error
	return t, err
}

// SetEnrollmentOpen sets enrollment_open.
func (r *Repository) SetEnrollmentOpen(ctx context.Context, id uuid.UUID, open bool) error {
	return r.q(ctx).Exec(`UPDATE courses SET enrollment_open = ?, updated_at = now() WHERE id = ?`, open, id).Error
}
