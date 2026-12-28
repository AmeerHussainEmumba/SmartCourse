package course

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/outlinecache"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Event types and the aggregate of the course events.
const (
	EventCoursePublished = "course.course_published"
	EventPublishFailed   = "course.publish_failed"
	AggregateCourse      = "course"
)

// Publishing is what the publish flow needs besides the database. Every field
// may be nil in a binary that does not use that part (course-worker builds a
// Service without a store).
type Publishing struct {
	Starter eventflow.Starter // starts PublishCourseWorkflow (course-api)
	Entries *auth.Entries     // Promote re-checks the instructor's entry
	Cache   *redis.Client     // outline cache
	Store   objectstore.Store // VerifyAssets, delete's files and the cleanup
	// Lifecycle starts archive and delete and runs unarchive (course queue).
	Lifecycle FlowRunner
}

// WithPublishing sets the publish dependencies.
func (s *Service) WithPublishing(p Publishing) *Service {
	s.pub = p
	return s
}

// ErrRemovalsNotConfirmed is the 409 of a publish that removes lessons without
// confirm_removals; its details carry the counts.
func errRemovalsNotConfirmed(removed int, students int64) error {
	e := apperrors.New(http.StatusConflict, "removals_not_confirmed",
		fmt.Sprintf("This publish removes %d lessons and affects %d active students. Publish again with confirm_removals=true.", removed, students))
	e.Details = map[string]any{"lessons_removed": removed, "active_students_affected": students}
	return e
}

var (
	errPublishSuperseded = apperrors.New(http.StatusConflict, "publish_superseded", "This publish run no longer owns the draft.")
	errNotAuthorized     = apperrors.New(http.StatusConflict, "instructor_not_authorized", "The instructor may no longer publish this course.")
	errAssetsUnavailable = apperrors.New(http.StatusServiceUnavailable, "asset_storage_unavailable", "Asset storage is not configured.")
)

// DraftChanges is GET /courses/{id}/draft/changes.
type DraftChanges struct {
	Added          []courserepo.LessonDiff
	Removed        []courserepo.LessonDiff
	ActiveStudents int64 // active students affected (0 when nothing is removed)
}

// Changes compares the draft with the live version.
func (s *Service) Changes(ctx context.Context, caller Caller, courseID uuid.UUID) (DraftChanges, error) {
	if _, err := s.owned(ctx, s.repo, caller, courseID, false); err != nil {
		return DraftChanges{}, mapErr(err)
	}
	if _, err := s.repo.Version(ctx, courseID, domain.SlotDraft); err != nil {
		if errors.Is(err, courserepo.ErrNotFound) {
			return DraftChanges{}, domain.ErrNoDraft
		}
		return DraftChanges{}, unavailable(err)
	}
	return s.changes(ctx, s.repo, courseID)
}

func (s *Service) changes(ctx context.Context, repo *courserepo.Repository, courseID uuid.UUID) (DraftChanges, error) {
	added, removed, err := repo.DraftChanges(ctx, courseID)
	if err != nil {
		return DraftChanges{}, unavailable(err)
	}
	d := DraftChanges{Added: added, Removed: removed}
	if len(removed) > 0 {
		if d.ActiveStudents, err = repo.CountActiveEnrollments(ctx, courseID); err != nil {
			return DraftChanges{}, unavailable(err)
		}
	}
	return d, nil
}

// PublishStarted is POST /courses/{id}/publish's 202.
type PublishStarted struct {
	WorkflowID string
	// AlreadyRunning is a second click: the running publish is returned.
	AlreadyRunning bool
}

// Publish is POST /courses/{id}/publish (sequence doc, flow 7). In one
// transaction it locks the course and the draft, returns the running publish
// if there is one, refuses removals that are not confirmed, and claims the
// draft for a new run; then it starts that run. If the start fails the claim
// is dropped again (best effort; the release job does it otherwise) and the
// caller gets 503.
func (s *Service) Publish(ctx context.Context, caller Caller, courseID uuid.UUID, confirmRemovals bool) (PublishStarted, error) {
	if s.pub.Starter == nil {
		return PublishStarted{}, apperrors.ErrUnavailable
	}
	var out PublishStarted
	var in publishflow.Input
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		c, err := s.owned(ctx, repo, caller, courseID, true)
		if err != nil {
			return err
		}
		if c.Archived() {
			return domain.ErrCourseArchived
		}
		draft, err := repo.LockDraft(ctx, courseID)
		if errors.Is(err, courserepo.ErrNotFound) {
			return domain.ErrNoDraft
		}
		if err != nil {
			return err
		}
		if draft.Publishing() {
			out = PublishStarted{WorkflowID: *draft.WorkflowID, AlreadyRunning: true}
			in = publishflow.Input{CourseID: courseID, VersionID: draft.ID}
			if draft.PublishStartedAt != nil {
				in.PromoteBy = promoteBy(*draft.PublishStartedAt)
			}
			return nil
		}
		ch, err := s.changes(ctx, repo, courseID)
		if err != nil {
			return err
		}
		if len(ch.Removed) > 0 && !confirmRemovals {
			return errRemovalsNotConfirmed(len(ch.Removed), ch.ActiveStudents)
		}
		out.WorkflowID = publishflow.WorkflowID(draft.ID, uuid.Must(uuid.NewV7()))
		startedAt, ok, err := repo.ClaimPublish(ctx, draft.ID, out.WorkflowID)
		if err != nil {
			return err
		}
		if !ok {
			return domain.ErrPublishRunning
		}
		in = publishflow.Input{CourseID: courseID, VersionID: draft.ID, PromoteBy: promoteBy(startedAt)}
		return nil
	})
	if err != nil {
		return PublishStarted{}, mapErr(err)
	}
	// The run is started without an execution timeout: a timeout could close
	// it between a committed Promote and the hand-off of course_published.
	// in.PromoteBy (the claim plus publishflow.Timeout) bounds it instead: the
	// workflow does not begin Promote after it. See PublishCourseWorkflow.
	if out.AlreadyRunning {
		// Start the stored run again: if it is there this joins it, and if
		// course-api died between the claim and the start, this is the start.
		// Its deadline still counts from the claim, so a run started late is
		// released at once instead of outliving the release job's cutoff.
		if err := s.pub.Starter.Start(ctx, publishflow.WorkflowName, out.WorkflowID, in); err != nil {
			return PublishStarted{}, apperrors.ErrUnavailable.Wrap(err)
		}
		return out, nil
	}
	if err := s.pub.Starter.Start(ctx, publishflow.WorkflowName, out.WorkflowID, in); err != nil {
		// Drop the claim so the instructor can try again at once. If the start
		// did reach Temporal, the run's steps are refused (it no longer owns
		// the draft) and its Release changes nothing.
		if _, rerr := s.repo.ReleasePublish(context.WithoutCancel(ctx), in.VersionID, out.WorkflowID, nil); rerr != nil {
			slog.WarnContext(ctx, "publish start failed and the claim was not dropped; the release job will", slog.String("workflow_id", out.WorkflowID), slog.Any("error", rerr))
		}
		return PublishStarted{}, apperrors.ErrUnavailable.Wrap(err)
	}
	return out, nil
}

// promoteBy is the deadline for a run claimed at startedAt to begin Promote.
func promoteBy(startedAt time.Time) time.Time { return startedAt.Add(publishflow.Timeout).UTC() }

// Publish states.
const (
	StatusNeverPublished = "draft"
	StatusPublishing     = "publishing"
	StatusLive           = "live"
	StatusFailed         = "failed"
)

// PublishStatus is GET /courses/{id}/publish-status, read from the draft row.
type PublishStatus struct {
	Status    string
	StartedAt *time.Time
	Step      string
	Reason    string
}

// Status reads the publish state.
func (s *Service) Status(ctx context.Context, caller Caller, courseID uuid.UUID) (PublishStatus, error) {
	c, err := s.owned(ctx, s.repo, caller, courseID, false)
	if err != nil {
		return PublishStatus{}, mapErr(err)
	}
	draft, err := s.repo.Version(ctx, courseID, domain.SlotDraft)
	switch {
	case errors.Is(err, courserepo.ErrNotFound):
		// No draft: the last publish went live (or the course was never drafted).
	case err != nil:
		return PublishStatus{}, unavailable(err)
	case draft.Publishing():
		return PublishStatus{Status: StatusPublishing, StartedAt: draft.PublishStartedAt}, nil
	case draft.PublishError != nil:
		step, reason, _ := strings.Cut(*draft.PublishError, ": ")
		return PublishStatus{Status: StatusFailed, Step: step, Reason: reason}, nil
	}
	if c.FirstPublishedAt != nil {
		return PublishStatus{Status: StatusLive}, nil
	}
	return PublishStatus{Status: StatusNeverPublished}, nil
}

// ---- the steps (course's internal API) ----

// StepFailure is a step failure the workflow records as the failed step and
// reason after its retries (a missing asset may still arrive).
type StepFailure struct{ Reason string }

func (e *StepFailure) Error() string { return "publish step failed: " + e.Reason }

// ownsDraft locks the course's draft and checks that the run workflowID holds
// its publish lock and that it is still in.VersionID.
func ownsDraft(ctx context.Context, repo *courserepo.Repository, in publishflow.Input, workflowID string) (domain.Version, error) {
	draft, err := repo.LockDraft(ctx, in.CourseID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return domain.Version{}, errPublishSuperseded
	}
	if err != nil {
		return domain.Version{}, err
	}
	if draft.ID != in.VersionID || draft.WorkflowID == nil || *draft.WorkflowID != workflowID {
		return domain.Version{}, errPublishSuperseded
	}
	return draft, nil
}

// readStep runs fn in a transaction that holds the draft lock of an owning run,
// so a step never works on a draft another run (or an edit) now owns.
func (s *Service) readStep(ctx context.Context, f step.Flow, in publishflow.Input, fn func(repo *courserepo.Repository, draft domain.Version) error) error {
	return mapErr(s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		draft, err := ownsDraft(ctx, repo, in, f.WorkflowID)
		if err != nil {
			return err
		}
		return fn(repo, draft)
	}))
}

// StepStart confirms the run owns the draft (locked when it was claimed, so
// edits already answer 409).
func (s *Service) StepStart(ctx context.Context, f step.Flow, in publishflow.Input) error {
	return s.readStep(ctx, f, in, func(*courserepo.Repository, domain.Version) error { return nil })
}

// StepValidate checks the draft can go live: a title, at least one lesson, and
// the module and lesson budgets. A failure is final (no retry).
func (s *Service) StepValidate(ctx context.Context, f step.Flow, in publishflow.Input) error {
	return s.readStep(ctx, f, in, func(repo *courserepo.Repository, draft domain.Version) error {
		if strings.TrimSpace(draft.Title) == "" {
			return invalid("the course has no title")
		}
		modules, lessons, perModule, err := repo.ContentCounts(ctx, draft.ID)
		if err != nil {
			return err
		}
		switch {
		case lessons == 0:
			return invalid("the course has no lessons")
		case modules > domain.MaxModules:
			return invalid(fmt.Sprintf("the course has more than %d modules", domain.MaxModules))
		case perModule > domain.MaxLessonsPerModule:
			return invalid(fmt.Sprintf("a module has more than %d lessons", domain.MaxLessonsPerModule))
		}
		return nil
	})
}

func invalid(reason string) error {
	return apperrors.New(http.StatusUnprocessableEntity, "publish_invalid", reason)
}

// StepVerifyAssets checks every asset the draft's lessons name exists in the
// object store under this course. Every key is first checked to be under this
// course (a foreign key is a 422 before any object store call); then the keys
// are checked with at most AssetCheckWorkers Stat calls at once
// (CheckAssets). A missing one is a StepFailure (retried, then recorded).
func (s *Service) StepVerifyAssets(ctx context.Context, f step.Flow, in publishflow.Input) error {
	var keys []string
	if err := s.readStep(ctx, f, in, func(repo *courserepo.Repository, draft domain.Version) error {
		var err error
		keys, err = repo.AssetKeys(ctx, draft.ID)
		return err
	}); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	if s.pub.Store == nil {
		return errAssetsUnavailable
	}
	for _, k := range keys {
		if ValidateAssetKey(k, in.CourseID) != nil {
			return invalid("an asset belongs to another course")
		}
	}
	return CheckAssets(ctx, s.pub.Store, keys, AssetCheckWorkers)
}

// AssetCheckWorkers bounds the object store calls one VerifyAssets makes at
// once. A draft may name hundreds of assets; one Stat at a time is slow, and
// one goroutine per key would open hundreds of connections to the store.
const AssetCheckWorkers = 8

// CheckAssets Stats every key with at most workers calls at once (fewer when
// there are fewer keys). Workers take key indexes from a channel. The first
// failure cancels the context of the others and stops the feed; CheckAssets
// returns only after every worker has stopped, so no goroutine outlives it.
// A missing key is a StepFailure naming it; any other error is returned as
// it is (retried). A cancelled ctx stops the check with its error.
func CheckAssets(ctx context.Context, store objectstore.Store, keys []string, workers int) error {
	if len(keys) == 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		mu    sync.Mutex
		first error
		wg    sync.WaitGroup
	)
	fail := func(err error) {
		mu.Lock()
		if first == nil {
			first = err
		}
		mu.Unlock()
		cancel()
	}
	jobs := make(chan int)
	for range max(1, min(workers, len(keys))) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				if ctx.Err() != nil {
					continue // drain: a failure already stopped the check
				}
				if _, err := store.Stat(ctx, keys[i]); err != nil {
					if errors.Is(err, objectstore.ErrNotFound) {
						err = &StepFailure{Reason: "an asset is missing: " + truncate(keys[i], 150)}
					}
					fail(err)
				}
			}
		}()
	}
feed:
	for i := range keys {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if first != nil {
		return first
	}
	return ctx.Err() // the caller's cancel, when no Stat failed first
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// StepBuildOutline builds the draft's outline from its rows, under the draft
// lock, to check it reads. It writes nothing: the cache is written only after
// Promote, by StepRefreshCache, from the version that is then live. So no
// draft's outline is ever in the cache.
func (s *Service) StepBuildOutline(ctx context.Context, f step.Flow, in publishflow.Input) error {
	return s.readStep(ctx, f, in, func(repo *courserepo.Repository, draft domain.Version) error {
		_, err := repo.Outline(ctx, draft)
		return err
	})
}

// promoteResult is what Promote stores in flow_results.
type promoteResult struct {
	Result publishflow.Promoted  `json:"result"`
	Event  *eventflow.EventInput `json:"event"`
}

// StepPromote is the deciding step: it re-reads the instructor's authorization
// entry, then in one transaction takes the course's advisory lock exclusively
// (lesson completions wait), locks the course and the draft, refuses a run
// that no longer owns the draft, swaps the draft in as live and describes
// course.course_published. Search follows in the same commit (it reads the
// live version's generated search_vector). Promote does not touch the cache
// Redis (it still reads the instructor's auth entry): the RefreshCache step
// writes the new outline key and drops the old one.
func (s *Service) StepPromote(ctx context.Context, f step.Flow, in publishflow.Input) (publishflow.Promoted, *eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (promoteResult, error) {
		repo := s.repo.WithTx(tx)
		// The Redis read comes before any course lock, so a slow Redis never
		// holds up the course's lesson completions and enrollments. It stays
		// inside step.Run: a retry after a commit gets the stored result and
		// is not re-checked.
		owner, err := repo.Course(ctx, in.CourseID)
		if errors.Is(err, courserepo.ErrNotFound) {
			return promoteResult{}, errPublishSuperseded // the course was deleted
		}
		if err != nil {
			return promoteResult{}, err
		}
		if err := s.instructorMayPublish(ctx, owner.InstructorID); err != nil {
			return promoteResult{}, err
		}
		if err := repo.TakeCourseAdvisoryLock(ctx, in.CourseID, true); err != nil {
			return promoteResult{}, err
		}
		c, err := repo.LockCourse(ctx, in.CourseID)
		if errors.Is(err, courserepo.ErrNotFound) {
			return promoteResult{}, errPublishSuperseded
		}
		if err != nil {
			return promoteResult{}, err
		}
		if c.Archived() {
			return promoteResult{}, domain.ErrCourseArchived
		}
		draft, err := ownsDraft(ctx, repo, in, f.WorkflowID)
		if err != nil {
			return promoteResult{}, err
		}
		var out promoteResult
		if live, err := repo.Version(ctx, in.CourseID, domain.SlotLive); err == nil {
			out.Result.PreviousVersionID = &live.ID
			_, removed, err := repo.DraftChanges(ctx, in.CourseID)
			if err != nil {
				return promoteResult{}, err
			}
			out.Result.RemovedLessons = len(removed) > 0
		} else if !errors.Is(err, courserepo.ErrNotFound) {
			return promoteResult{}, err
		}
		if err := repo.Promote(ctx, in.CourseID, draft.ID); err != nil {
			return promoteResult{}, err
		}
		ev, err := f.Event(ctx, tx, EventCoursePublished, AggregateCourse, in.CourseID, map[string]any{
			"course_id": in.CourseID, "version_id": draft.ID, "title": draft.Title, "instructor_id": c.InstructorID,
		}, &c.InstructorID)
		if err != nil {
			return promoteResult{}, err
		}
		out.Event = &ev
		return out, nil
	})
	if err != nil {
		return publishflow.Promoted{}, nil, mapErr(err)
	}
	return res.Result, res.Event, nil
}

// StepRefreshCache runs after Promote (the workflow runs it beside the
// hand-off of course_published). If in.VersionID is still the course's live
// version, it writes that version's outline key from Postgres and drops the
// key of the version it replaced. If not (a newer publish or a delete came
// first), it changes nothing, so a late step of a superseded run
// cannot write over a newer one. A Redis error is returned, so the step is
// retried. The step is idempotent: a live version never changes, so writing
// its key twice writes the same value. The Drop of the replaced version's key
// is attempted even when the Put fails, so a Put error does not also leave
// the old content in the cache; the Put error is returned after it.
//
// It takes no lock: the live check and the outline are read in one
// read-only snapshot, and the Redis calls come after it. If a newer Promote
// commits between the snapshot and the write, the key written is that of a
// version no longer live: nobody reads it (the catalogue reads the live
// version's key) and it expires (outlinecache.TTL).
//
// The search index is not a step: search reads the generated search_vector of
// the live version, so Promote's own commit updates it (ADR-0040).
func (s *Service) StepRefreshCache(ctx context.Context, _ step.Flow, in publishflow.CacheInput) error {
	if s.pub.Cache == nil {
		return nil
	}
	var o domain.Outline
	live := false
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		v, err := repo.Version(ctx, in.CourseID, domain.SlotLive)
		if errors.Is(err, courserepo.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if v.ID != in.VersionID {
			return nil
		}
		live = true
		o, err = repo.Outline(ctx, v)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return unavailable(err)
	}
	if !live {
		return nil
	}
	putErr := outlinecache.Put(ctx, s.pub.Cache, in.VersionID, o.Modules)
	var dropErr error
	if in.PreviousVersionID != nil && *in.PreviousVersionID != in.VersionID {
		dropErr = outlinecache.Drop(ctx, s.pub.Cache, *in.PreviousVersionID)
	}
	if err := errors.Join(putErr, dropErr); err != nil {
		return unavailable(err)
	}
	return nil
}

// instructorMayPublish re-reads the instructor's authorization entry: an
// instructor suspended, demoted or signed out everywhere since the click does
// not get the course published.
func (s *Service) instructorMayPublish(ctx context.Context, instructor uuid.UUID) error {
	if s.pub.Entries == nil {
		return errors.New("publish: no authorization entries configured")
	}
	u, found, err := s.pub.Entries.ReadUser(ctx, instructor)
	if err != nil {
		return err // Redis down: retried
	}
	if !found || u.Role != "instructor" || u.Status != "active" {
		return errNotAuthorized
	}
	return nil
}

// releaseResult is what Release stores in flow_results.
type releaseResult struct {
	Result publishflow.Released  `json:"result"`
	Event  *eventflow.EventInput `json:"event"`
}

// StepRelease unlocks the draft of in.WorkflowID's run (only while that run
// still holds it), records the failed step and reason for the instructor, and
// describes course.publish_failed. The live version is untouched.
func (s *Service) StepRelease(ctx context.Context, f step.Flow, in publishflow.ReleaseInput) (publishflow.Released, *eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (releaseResult, error) {
		repo := s.repo.WithTx(tx)
		c, err := repo.Course(ctx, in.CourseID)
		if errors.Is(err, courserepo.ErrNotFound) {
			return releaseResult{}, nil
		}
		if err != nil {
			return releaseResult{}, err
		}
		draft, err := repo.LockDraft(ctx, in.CourseID)
		if errors.Is(err, courserepo.ErrNotFound) {
			return releaseResult{}, nil
		}
		if err != nil {
			return releaseResult{}, err
		}
		failure := truncate(in.Step+": "+in.Reason, 300)
		ok, err := repo.ReleasePublish(ctx, in.VersionID, in.WorkflowID, &failure)
		if err != nil || !ok {
			return releaseResult{}, err
		}
		// Nothing to clean in the cache: no step writes a draft's outline key.
		ev, err := f.Event(ctx, tx, EventPublishFailed, AggregateCourse, in.CourseID, map[string]any{
			"course_id": in.CourseID, "version_id": in.VersionID, "title": draft.Title, "instructor_id": c.InstructorID,
			"failed_activity": in.Step, "reason": in.Reason, "failed_at": time.Now().UTC().Format(time.RFC3339Nano),
		}, &c.InstructorID)
		if err != nil {
			return releaseResult{}, err
		}
		return releaseResult{Result: publishflow.Released{Released: true}, Event: &ev}, nil
	})
	if err != nil {
		return publishflow.Released{}, nil, mapErr(err)
	}
	return res.Result, res.Event, nil
}

// StalePublishes lists drafts whose publish started more than
// publishflow.ReleaseAfter ago (course-worker's release job).
func (s *Service) StalePublishes(ctx context.Context, limit int) ([]courserepo.StalePublish, error) {
	return s.repo.StalePublishes(ctx, publishflow.ReleaseAfter, limit)
}
