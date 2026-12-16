package course

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// PublishClaim is what ClaimPublish took the version from, so a failed
// workflow start can put it back exactly as it was.
type PublishClaim struct {
	PrevState      domain.VersionState
	PrevWorkflowID *string
	PrevError      *string
}

// ClaimPublish atomically moves a version to `publishing` and records its
// workflow ID and claim time, in ONE conditional UPDATE that runs before the
// Temporal workflow is started. It returns claimed=false when another publish
// already holds the version, which Service.Publish turns into a 409.
//
// A version can be claimed from `draft` or `publish_failed` (a retry), or from
// `publishing` only when that earlier claim is older than staleAfter (or has
// no timestamp), i.e. the process that took it died before the workflow ran
// to completion. Doing this before the workflow starts, and never again after,
// is what keeps a fast-failing workflow's own `publish_failed` write from being
// overwritten by a late "publishing" write.
func (r *Repository) ClaimPublish(ctx context.Context, id uuid.UUID, workflowID string, staleAfter time.Duration) (PublishClaim, bool, error) {
	var prevState string
	var prevWorkflow, prevError sql.NullString
	err := r.db.WithContext(ctx).Raw(`
		WITH prev AS (
			SELECT id, state, workflow_id, publish_error, publish_started_at
			FROM course_versions WHERE id = ? FOR UPDATE
		)
		UPDATE course_versions v
		SET state = 'publishing', workflow_id = ?, publish_error = NULL, publish_started_at = now()
		FROM prev
		WHERE v.id = prev.id
		  AND (prev.state IN ('draft', 'publish_failed')
		       OR (prev.state = 'publishing'
		           AND (prev.publish_started_at IS NULL
		                OR prev.publish_started_at < now() - make_interval(secs => ?))))
		RETURNING prev.state::text, prev.workflow_id, prev.publish_error`,
		id, workflowID, staleAfter.Seconds()).Row().Scan(&prevState, &prevWorkflow, &prevError)
	if errors.Is(err, sql.ErrNoRows) {
		return PublishClaim{}, false, nil
	}
	if err != nil {
		return PublishClaim{}, false, err
	}
	c := PublishClaim{PrevState: domain.VersionState(prevState)}
	if prevWorkflow.Valid {
		c.PrevWorkflowID = &prevWorkflow.String
	}
	if prevError.Valid {
		c.PrevError = &prevError.String
	}
	return c, true, nil
}

// ReleasePublish undoes ClaimPublish when the workflow could not be started,
// restoring the version's previous state, workflow ID and error. It only acts
// if this claim is still the current one (state `publishing` with the same
// workflow ID), so it can never clobber a newer claim or the workflow's own
// terminal state.
func (r *Repository) ReleasePublish(ctx context.Context, id uuid.UUID, workflowID string, c PublishClaim) error {
	return r.db.WithContext(ctx).Exec(`
		UPDATE course_versions
		SET state = ?::version_state, workflow_id = ?, publish_error = ?, publish_started_at = NULL
		WHERE id = ? AND state = 'publishing' AND workflow_id = ?`,
		string(c.PrevState), c.PrevWorkflowID, c.PrevError, id, workflowID).Error
}

// StalePublish is a `publishing` version whose claim is old enough that the
// workflow it names should already be running (or finished).
type StalePublish struct {
	VersionID  uuid.UUID
	WorkflowID string
	// StartedAt is the claim time as stored, kept so ReleaseStalePublish can
	// guard on exactly this claim. Zero when the row has no timestamp.
	StartedAt *time.Time
}

// ListStalePublishes returns versions still `publishing` whose claim is older
// than grace (or has no timestamp, as rows from before migration 000006 do).
// The grace period must comfortably exceed the gap between ClaimPublish and
// ExecuteWorkflow in Service.Publish, or a publish that is merely about to
// start would be reported as dead.
func (r *Repository) ListStalePublishes(ctx context.Context, grace time.Duration, limit int) ([]StalePublish, error) {
	var rows []struct {
		ID               uuid.UUID
		WorkflowID       *string
		PublishStartedAt *time.Time
	}
	err := r.db.WithContext(ctx).Raw(`
		SELECT id, workflow_id, publish_started_at
		FROM course_versions
		WHERE state = 'publishing'
		  AND (publish_started_at IS NULL OR publish_started_at < now() - make_interval(secs => ?))
		ORDER BY publish_started_at NULLS FIRST
		LIMIT ?`, grace.Seconds(), limit).Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	out := make([]StalePublish, 0, len(rows))
	for _, row := range rows {
		sp := StalePublish{VersionID: row.ID, StartedAt: row.PublishStartedAt}
		if row.WorkflowID != nil {
			sp.WorkflowID = *row.WorkflowID
		}
		out = append(out, sp)
	}
	return out, nil
}

// ReleaseStalePublish moves a `publishing` version to `publish_failed` with
// reason, but only if it is still `publishing` under the SAME claim (workflow
// ID and claim timestamp) that ListStalePublishes saw. A workflow that
// completed in between (state `ready`), a failure the workflow recorded itself,
// or a fresh claim by a retry all make the guard fail, so reconciliation can
// never overwrite a legitimate result. Returns whether a row changed; running
// it twice is harmless.
func (r *Repository) ReleaseStalePublish(ctx context.Context, sp StalePublish, reason string) (bool, error) {
	res := r.db.WithContext(ctx).Exec(`
		UPDATE course_versions
		SET state = 'publish_failed', publish_error = ?, publish_started_at = NULL
		WHERE id = ? AND state = 'publishing'
		  AND workflow_id IS NOT DISTINCT FROM ?
		  AND publish_started_at IS NOT DISTINCT FROM ?`,
		reason, sp.VersionID, nullableString(sp.WorkflowID), sp.StartedAt)
	return res.RowsAffected > 0, res.Error
}
