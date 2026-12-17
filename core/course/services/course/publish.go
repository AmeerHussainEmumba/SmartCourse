package course

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	temporalclient "go.temporal.io/sdk/client"
	"gorm.io/gorm"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// --- publish -----------------------------------------------------------------
//
// M2 implements RFC §7.4's full activity graph as a Temporal workflow
// (core/course/publishflow's PublishCourseWorkflow, ADR-0009/0025):
//
//	ValidateMetadata -> {VerifyAssets, ComputeMetadata} -> BuildOutline -> {IndexSearch, WarmCache} -> PromoteVersion
//
// Every exported method below this comment up to PromoteAndPublish is one
// node in that graph — plain, Temporal-agnostic Go methods on Service, each
// independently retryable because Temporal calls them as separate
// activities (the orchestrator's HTTP activities call these through core/course/internalapi; the
// Temporal SDK import stays out of this package entirely, matching RFC
// §4.4's module-boundary discipline extended to the new package). This
// replaces M1's runPublishChecks/validateMetadata/validateLessonContent,
// which bundled the same checks into one errgroup inside a single
// synchronous call — real concurrency, but none of it survived a process
// crash mid-publish, which is exactly what Temporal buys.
//
// InitAnalytics isn't one of these methods: analytics already recomputes
// course_stats from the course.course_published event
// PromoteAndPublish returns, which the publish workflow sends to Kafka (ADR-0021, ADR-0037). Adding
// a second, synchronous write here would race that idempotent recompute
// for no benefit — ADR-0025 documents this as a deliberate omission, not a
// gap.

// Publish starts the publish workflow and returns immediately (RFC §7.5:
// 202, not 200, as of M2) — it does not wait for ValidateMetadata or
// anything else to run.
//
// The version is claimed first: one conditional UPDATE moves it from
// draft/publish_failed to `publishing` (ClaimPublish) BEFORE the workflow is
// started. A second publish while that claim is live gets 409
// publish_in_progress rather than attaching to the running workflow, and the
// workflow's own state writes (publish_failed, ready) can never be overwritten
// by a late "publishing" write. If the workflow cannot be started the claim is
// released (ReleasePublish) so the course is not left wedged; a claim older
// than publishClaimStaleAfter is treated as abandoned and may be reclaimed.
// The workflow ID stays deterministic (publish-{course_id}-{version_number},
// RFC §7.5), on top of idx_one_draft_per_course's storage-layer guard against
// two different drafts racing. ADR-0028 records the change.
func (s *Service) Publish(ctx context.Context, courseID, instructorID uuid.UUID) (*apiv1.PublishAcceptedResponse, error) {
	c, err := s.requireOwner(ctx, courseID, instructorID)
	if err != nil {
		return nil, err
	}
	if c.ArchivedAt != nil {
		return nil, errCourseArchived
	}
	if c.DraftVersionID == nil {
		return nil, errNoDraft
	}
	draft, err := s.repo.GetVersionByID(ctx, *c.DraftVersionID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}

	workflowID := fmt.Sprintf("publish-%s-%d", courseID, draft.VersionNumber)

	// Claim the version BEFORE starting the workflow. One conditional UPDATE
	// moves it to `publishing`; if another publish already holds it we say so
	// (409) instead of attaching to the running workflow. Writing the state
	// first also means the workflow's own transitions (publish_failed, ready)
	// can never be overwritten by a late "publishing" write.
	claim, claimed, err := s.repo.ClaimPublish(ctx, draft.ID, workflowID, publishClaimStaleAfter)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	if !claimed {
		return nil, errPublishRunning
	}

	_, err = s.temporal.ExecuteWorkflow(ctx, temporalclient.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: s.taskQueue,
	}, publishflow.WorkflowName, publishflow.PublishWorkflowInput{
		CourseID: courseID, VersionID: draft.ID, OldVersionID: c.PublishedVersionID, Title: draft.Title,
	})
	if err != nil {
		// The workflow did not start, so nothing will ever move this version
		// out of `publishing`: put it back, or the course would be wedged
		// until the claim goes stale. Use a fresh context, since ctx may be
		// the very thing that failed (a cancelled request).
		relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if relErr := s.repo.ReleasePublish(relCtx, draft.ID, workflowID, claim); relErr != nil {
			return nil, apperrors.ErrUnavailable.Wrap(fmt.Errorf("start publish workflow: %w (and releasing the publish claim failed: %v)", err, relErr))
		}
		return nil, apperrors.ErrUnavailable.Wrap(fmt.Errorf("start publish workflow: %w", err))
	}
	return &apiv1.PublishAcceptedResponse{WorkflowID: workflowID, State: string(domain.StatePublishing)}, nil
}

// GetPublishStatus backs GET /courses/{id}/publish-status (RFC §7.5) — it
// reads course_versions directly, never Temporal's API: every state
// transition a client cares about (publishing/ready/publish_failed) is
// already written to Postgres by the activities below, which is also the
// system of record every other read in this module uses. Querying Temporal
// instead would mean this endpoint has a dependency GetPublishedDetail and
// ListCatalogue don't, for data that's already sitting in the same row.
func (s *Service) GetPublishStatus(ctx context.Context, courseID, instructorID uuid.UUID) (*apiv1.PublishStatusResponse, error) {
	c, err := s.requireOwner(ctx, courseID, instructorID)
	if err != nil {
		return nil, err
	}
	// The draft, if one exists, is the version actually publishing or
	// having just failed to — once PromoteAndPublish commits, the draft
	// pointer is cleared and the published version itself holds the
	// terminal "ready" state instead.
	versionID := c.DraftVersionID
	if versionID == nil {
		versionID = c.PublishedVersionID
	}
	if versionID == nil {
		return nil, apperrors.ErrNotFound
	}
	v, err := s.repo.GetVersionByID(ctx, *versionID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return &apiv1.PublishStatusResponse{WorkflowID: v.WorkflowID, State: string(v.State), Error: v.PublishError}, nil
}

// ValidateMetadata is the ValidateMetadata activity (RFC §7.4 — "None" in
// the retry column: a failure here is the instructor's error, not a
// transient one, so the workflow marks the version failed immediately
// rather than retrying).
func (s *Service) ValidateMetadata(ctx context.Context, versionID uuid.UUID) error {
	v, err := s.repo.GetVersionByID(ctx, versionID)
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	if v.Title == "" {
		return apperrors.ErrValidation.Wrap(domain.ReasonTitleRequired)
	}
	mods, err := s.repo.ListModules(ctx, v.ID)
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	if len(mods) == 0 {
		return apperrors.ErrValidation.Wrap(domain.ReasonNoModules)
	}
	lessons, err := s.repo.CountLessons(ctx, v.ID)
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	if lessons == 0 {
		return apperrors.ErrValidation.Wrap(domain.ReasonNoLessons)
	}
	return nil
}

// VerifyAssets is the RFC §7.4 activity of the same name. Two independent
// checks run over the draft's lessons, concurrent with ComputeMetadata:
//
//  1. Every lesson's actual content is scanned for size. Defense in depth
//     beyond the DB's own CHECK constraint: this fails as a clean 400-equivalent
//     before publish, rather than a raw constraint violation if the
//     application-level check at write time is ever bypassed.
//  2. Every asset key a lesson references (asset_key) must be a key this service
//     issued for THIS course, must exist in object storage (StatObject), and
//     must match the allowed type and size (RFC §7.4 A2: existence, content
//     type and size, never the content itself). A missing or invalid asset
//     fails the publish before PromoteAndPublish, so the live version is never
//     touched. Lessons that reference no asset are not affected.
func (s *Service) VerifyAssets(ctx context.Context, versionID uuid.UUID) error {
	v, err := s.repo.GetVersionByID(ctx, versionID)
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	mods, err := s.repo.ListModules(ctx, versionID)
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	refs := map[string]string{} // asset key -> title of a lesson referencing it
	for _, m := range mods {
		lessons, err := s.repo.ListLessons(ctx, m.ID)
		if err != nil {
			return apperrors.ErrInternal.Wrap(err)
		}
		for _, l := range lessons {
			if len(l.Content) >= domain.MaxLessonContentBytes {
				return errContentTooLarge.Wrap(domain.ReasonContentTooLarge)
			}
			if l.AssetKey != nil && *l.AssetKey != "" {
				if _, seen := refs[*l.AssetKey]; !seen {
					refs[*l.AssetKey] = l.Title
				}
			}
		}
	}
	return s.verifyLessonAssets(ctx, v.CourseID, refs)
}

// ComputeMetadata is the ComputeMetadata activity — lesson count and total
// duration, recomputed from the draft's actual content tree rather than
// trusted from incremental updates made while authoring.
func (s *Service) ComputeMetadata(ctx context.Context, versionID uuid.UUID) error {
	if err := s.repo.RecomputeVersionTotals(ctx, versionID); err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	return nil
}

// BuildOutline is the BuildOutline activity — assembles everything
// IndexSearch and WarmCache need in one pass (one set of DB reads, not two)
// and pre-marshals the course detail payload WarmCache writes to Redis
// verbatim, so a cache hit never re-serializes anything.
func (s *Service) BuildOutline(ctx context.Context, courseID, versionID uuid.UUID) (*publishflow.PublishOutline, error) {
	c, err := s.repo.GetCourseByID(ctx, courseID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	v, err := s.repo.GetVersionByID(ctx, versionID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}

	// BuildOutline runs before PromoteAndPublish (RFC §7.4 — the cache
	// must already be warm the instant the pointer swap makes the course
	// live, not built afterward). At this point c and v still reflect the
	// DRAFT's pre-promotion state: c.DraftVersionID is still set,
	// c.PublishedVersionID may still point at the OLD version or be nil,
	// and v.State is "publishing", not "ready". Caching that snapshot
	// verbatim would mean GetPublishedDetail's first cache hit after a
	// publish serves a course that still looks unpublished — caught live
	// (`make dev-workflow` + a real publish), not by inspection. published
	// and readyVersion are what the row WILL read as the instant
	// PromoteAndPublish's transaction commits — deterministic, since
	// PromoteVersion (repository.go) sets exactly these three fields.
	published := *c
	published.PublishedVersionID = &v.ID
	published.DraftVersionID = nil
	readyVersion := *v
	readyVersion.State = domain.StateReady

	detail, err := s.loadDetail(ctx, &published, &readyVersion)
	if err != nil {
		return nil, err
	}
	instructorName, err := s.repo.GetInstructorName(ctx, c.InstructorID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	detailJSON, err := json.Marshal(detail)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return &publishflow.PublishOutline{
		CourseID: c.ID, VersionID: v.ID, VersionNumber: v.VersionNumber, Slug: c.Slug,
		Title: v.Title, Description: v.Description, InstructorName: instructorName,
		Category: v.Category, Level: v.Level, Tags: []string(v.Tags),
		EnrollmentCount: c.EnrollmentCount, DetailJSON: detailJSON,
	}, nil
}

// IndexSearch is the IndexSearch activity (RFC §7.4, pulled forward from
// M3 per ADR-0025 rather than left as a no-op stand-in — GET
// /courses/search is live, not just this write side of it).
func (s *Service) IndexSearch(ctx context.Context, o *publishflow.PublishOutline) error {
	if err := s.repo.UpsertSearchIndex(ctx, o); err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	return nil
}

// WarmCache is the WarmCache activity (RFC §7.4, same pull-forward as
// IndexSearch) — writes the version-scoped Redis key GetPublishedDetail
// reads through. See cacheTTL's comment for why there's no explicit
// invalidation step: each version gets its own key.
func (s *Service) WarmCache(ctx context.Context, o *publishflow.PublishOutline) error {
	key := cacheKeyForVersion(o.CourseID, o.VersionNumber)
	if err := s.rdb.Set(ctx, key, o.DetailJSON, cacheTTL).Err(); err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	return nil
}

// PromoteAndPublish is the PromoteVersion activity — must run last (RFC
// §7.4: "the only one whose effect students can observe"). Promotion, the
// search-index refresh for the promoted version, and the
// description of the course.course_published event (its ordering number and
// payload) happen in one transaction, so they either all happen or none does;
// the workflow publishes the event afterwards. Temporal's at-least-once
// activity execution means this method must be safe to run twice, including two
// executions overlapping: step.Run returns a retry of the same activity its
// own stored result, and the idempotency guard runs INSIDE the transaction,
// after taking the course row lock, so exactly one execution promotes and
// describes the event (F-23). An archived course is never promoted (F-21).
func (s *Service) PromoteAndPublish(ctx context.Context, f step.Flow, courseID, versionID uuid.UUID, oldVersionID *uuid.UUID, title string) (*eventflow.EventInput, error) {
	// Read-only assembly of the index row (draft content does not change
	// under us); the write happens inside the transaction below.
	outline, err := s.BuildOutline(ctx, courseID, versionID)
	if err != nil {
		return nil, err
	}
	ev, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (*eventflow.EventInput, error) {
		txRepo := s.repo.WithTx(tx)
		c, err := txRepo.GetCourseForUpdate(ctx, courseID)
		if err != nil {
			return nil, err
		}
		if c.PublishedVersionID != nil && *c.PublishedVersionID == versionID {
			return nil, nil // already promoted by another run of this publish; it published the event
		}
		if c.ArchivedAt != nil {
			return nil, errCourseArchived
		}
		if err := txRepo.PromoteVersion(ctx, courseID, versionID, oldVersionID); err != nil {
			return nil, err
		}
		if err := txRepo.UpsertSearchIndex(ctx, outline); err != nil {
			return nil, err
		}
		// instructor_id is additive: consumers decode only the fields they need
		// (analytics ignores it today). It lets a consumer attribute the course to
		// its owner without reading course's schema (ADR-0024).
		e, err := f.Event(ctx, tx, "course.course_published", "course", courseID,
			map[string]any{"course_id": courseID, "version_id": versionID, "title": title, "instructor_id": c.InstructorID}, nil)
		if err != nil {
			return nil, err
		}
		return &e, nil
	})
	if err != nil {
		var appErr *apperrors.AppError
		if errors.As(err, &appErr) {
			return nil, err
		}
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return ev, nil
}

// MarkPublishFailed is the workflow's failure-handling step (RFC §7.4: "no
// compensation of prior activities is needed, because none of them
// affected the live version — a property of the design, not an
// oversight"). Called by the workflow with the triggering activity's error
// message; never from the HTTP path, which only ever starts a publish, not
// fails one.
//
// It returns course.publish_failed for the workflow to publish, only when this
// call moved the version to publish_failed: a version already failed (by the
// stale-publish reconciler) has had its event. Temporal retrying this activity
// after a committed first attempt gets the stored result back (step.Run),
// so the event is described once. failedActivity names the workflow activity
// whose final failure ended the publish.
func (s *Service) MarkPublishFailed(ctx context.Context, f step.Flow, versionID uuid.UUID, reason, failedActivity string) (*eventflow.EventInput, error) {
	// Postgres text rejects invalid UTF-8 and NUL; an activity error that
	// carried either would otherwise fail this step on every retry.
	reason = strings.ReplaceAll(strings.ToValidUTF8(reason, ""), "\x00", "")
	ev, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (*eventflow.EventInput, error) {
		changed, err := s.repo.WithTx(tx).FailVersion(ctx, versionID, reason)
		if err != nil || !changed {
			return nil, err
		}
		e, err := s.publishFailedEvent(ctx, tx, f, versionID, failedActivity, reason)
		if err != nil {
			return nil, err
		}
		return &e, nil
	})
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return ev, nil
}

// CleanupFailedPublish removes what a failed publish of versionID left in the
// derived stores: its search-index row (IndexSearch) and its version-scoped cache
// key (WarmCache). Both were invisible to students (search joins on the promoted
// version; nothing reads a version's cache key before it is promoted), so this
// only leaves nothing behind. It does nothing unless the version still exists
// and is publish_failed, so a version that was republished meanwhile, or the
// live one, is never touched, and it is idempotent: a retry or a second call
// removes nothing. The live version's row and key are never matched, because
// both are scoped by the failed version.
func (s *Service) CleanupFailedPublish(ctx context.Context, versionID uuid.UUID) error {
	v, err := s.repo.GetVersionByID(ctx, versionID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return nil
	}
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	if v.State != domain.StatePublishFailed {
		return nil
	}
	if _, err := s.repo.DeleteSearchIndexForVersion(ctx, v.CourseID, v.ID); err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	if err := s.rdb.Del(ctx, cacheKeyForVersion(v.CourseID, v.VersionNumber)).Err(); err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	return nil
}

// ReleaseStalePublish is the step of the release workflow that moves a stale
// `publishing` claim to publish_failed and describes course.publish_failed for
// it. The release is one UPDATE guarded on the claim that was read, so a publish
// that finished meanwhile, a failure the workflow recorded itself or a fresh
// claim is never overwritten; nil means the guard failed and there is no event.
func (s *Service) ReleaseStalePublish(ctx context.Context, f step.Flow, sp courserepo.StalePublish, reason string) (*eventflow.EventInput, error) {
	ev, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (*eventflow.EventInput, error) {
		changed, err := s.repo.WithTx(tx).ReleaseStalePublish(ctx, sp, reason)
		if err != nil || !changed {
			return nil, err
		}
		e, err := s.publishFailedEvent(ctx, tx, f, sp.VersionID, domain.FailedActivityReconciler, reason)
		if err != nil {
			return nil, err
		}
		return &e, nil
	})
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return ev, nil
}
