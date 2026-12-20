package course

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// ClaimPublish sets the draft's publish lock (workflow_id, publish_started_at)
// and clears the last failure, only if no run holds it, and returns the
// publish_started_at it wrote. ok is false when a run holds it. Call it with
// the draft row locked.
func (r *Repository) ClaimPublish(ctx context.Context, versionID uuid.UUID, workflowID string) (startedAt time.Time, ok bool, err error) {
	rows, err := r.q(ctx).Raw(`UPDATE course_versions SET workflow_id = ?, publish_started_at = clock_timestamp(), publish_error = NULL, updated_at = now()
		WHERE id = ? AND slot = 'draft' AND workflow_id IS NULL RETURNING publish_started_at`, workflowID, versionID).Rows()
	if err != nil {
		return time.Time{}, false, err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		return time.Time{}, false, rows.Err()
	}
	if err := rows.Scan(&startedAt); err != nil {
		return time.Time{}, false, err
	}
	return startedAt, true, rows.Err()
}

// ReleasePublish clears the draft's publish lock, only while workflowID still
// holds it, and records failure (nil keeps none). ok is false when another run
// (or none) holds it.
func (r *Repository) ReleasePublish(ctx context.Context, versionID uuid.UUID, workflowID string, failure *string) (ok bool, err error) {
	res := r.q(ctx).Exec(`UPDATE course_versions SET workflow_id = NULL, publish_started_at = NULL, publish_error = ?, updated_at = now()
		WHERE id = ? AND slot = 'draft' AND workflow_id = ?`, failure, versionID, workflowID)
	return res.RowsAffected == 1, res.Error
}

// Promote makes the draft draftID the course's live version: the old live
// version goes (its modules and lessons with it), the draft becomes live with
// its publish fields cleared, and first_published_at is set once. Call it
// under the course's exclusive advisory lock with the course and draft rows
// locked.
func (r *Repository) Promote(ctx context.Context, courseID, draftID uuid.UUID) error {
	if err := r.q(ctx).Exec(`DELETE FROM course_versions WHERE course_id = ? AND slot = 'live'`, courseID).Error; err != nil {
		return err
	}
	if err := r.q(ctx).Exec(`UPDATE course_versions SET slot = 'live', workflow_id = NULL, publish_started_at = NULL, publish_error = NULL, updated_at = now()
		WHERE id = ?`, draftID).Error; err != nil {
		return err
	}
	return r.q(ctx).Exec(`UPDATE courses SET first_published_at = coalesce(first_published_at, clock_timestamp()), updated_at = now() WHERE id = ?`, courseID).Error
}

// LessonDiff is a lesson the draft adds or removes, by lesson_key.
type LessonDiff struct {
	LessonKey uuid.UUID
	Title     string
}

// DraftChanges lists the lessons the course's draft adds to and removes from
// its live version (by lesson_key). Without a live version everything is
// added.
func (r *Repository) DraftChanges(ctx context.Context, courseID uuid.UUID) (added, removed []LessonDiff, err error) {
	const side = `SELECT l.lesson_key, l.title FROM lessons l JOIN course_versions v ON v.id = l.version_id
		WHERE v.course_id = ? AND v.slot = ?
		  AND NOT EXISTS (SELECT 1 FROM lessons o JOIN course_versions ov ON ov.id = o.version_id
		                   WHERE ov.course_id = ? AND ov.slot = ? AND o.lesson_key = l.lesson_key)
		ORDER BY l.title, l.lesson_key`
	scan := func(from, other string) ([]LessonDiff, error) {
		rows, err := r.q(ctx).Raw(side, courseID, from, courseID, other).Rows()
		if err != nil {
			return nil, err
		}
		defer func() { _ = rows.Close() }()
		var out []LessonDiff
		for rows.Next() {
			var d LessonDiff
			if err := rows.Scan(&d.LessonKey, &d.Title); err != nil {
				return nil, err
			}
			out = append(out, d)
		}
		return out, rows.Err()
	}
	if added, err = scan("draft", "live"); err != nil {
		return nil, nil, err
	}
	removed, err = scan("live", "draft")
	return added, removed, err
}

// CountActiveEnrollments counts the course's active enrollments.
func (r *Repository) CountActiveEnrollments(ctx context.Context, courseID uuid.UUID) (int64, error) {
	var n int64
	err := r.q(ctx).Raw(`SELECT count(*) FROM enrollments WHERE course_id = ? AND completed_at IS NULL AND withdrawn_at IS NULL`, courseID).Scan(&n).Error
	return n, err
}

// AssetKeys lists the distinct asset keys of a version's lessons.
func (r *Repository) AssetKeys(ctx context.Context, versionID uuid.UUID) ([]string, error) {
	var keys []string
	err := r.q(ctx).Raw(`SELECT DISTINCT asset_key FROM lessons WHERE version_id = ? AND asset_key IS NOT NULL ORDER BY asset_key`, versionID).Scan(&keys).Error
	return keys, err
}

// ContentCounts returns a version's module count, lesson count and the largest
// lesson count of one module.
func (r *Repository) ContentCounts(ctx context.Context, versionID uuid.UUID) (modules, lessons, maxPerModule int, err error) {
	err = r.q(ctx).Raw(`SELECT
		  (SELECT count(*) FROM modules WHERE version_id = ?),
		  (SELECT count(*) FROM lessons WHERE version_id = ?),
		  coalesce((SELECT max(c) FROM (SELECT count(*) AS c FROM lessons WHERE version_id = ? GROUP BY module_id) m), 0)`,
		versionID, versionID, versionID).Row().Scan(&modules, &lessons, &maxPerModule)
	return modules, lessons, maxPerModule, err
}

// StalePublish is a draft whose publish lock is older than the cutoff.
type StalePublish struct {
	CourseID   uuid.UUID
	VersionID  uuid.UUID
	WorkflowID string
}

// StalePublishes lists drafts locked by a publish that started more than
// olderThan ago, oldest first.
func (r *Repository) StalePublishes(ctx context.Context, olderThan time.Duration, limit int) ([]StalePublish, error) {
	rows, err := r.q(ctx).Raw(`SELECT course_id, id, workflow_id FROM course_versions
		WHERE slot = 'draft' AND workflow_id IS NOT NULL AND publish_started_at < now() - make_interval(secs => ?)
		ORDER BY publish_started_at LIMIT ?`, olderThan.Seconds(), limit).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []StalePublish
	for rows.Next() {
		var s StalePublish
		if err := rows.Scan(&s.CourseID, &s.VersionID, &s.WorkflowID); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
