package course

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Lifecycle event types.
const (
	EventCourseArchived   = "course.course_archived"
	EventCourseUnarchived = "course.course_unarchived"
	EventCourseDeleted    = "course.course_deleted"
)

// FlowRunner starts a flow (archive, delete) or starts it and waits
// (unarchive); eventflow.TemporalRunner is one.
type FlowRunner interface {
	eventflow.Starter
	eventflow.Runner
}

var (
	errLifecycleRunning = apperrors.New(http.StatusConflict, "lifecycle_running", "An archive or delete of this course is running. Try again when it ends.")
	errNotArchived      = apperrors.New(http.StatusConflict, "not_archived", "This course is not archived.")
	errIsPrerequisite   = apperrors.New(http.StatusConflict, "is_prerequisite", "Another course lists this course as a prerequisite. Remove it there first.")
	errLifecycleLost    = apperrors.New(http.StatusConflict, "lifecycle_superseded", "This run no longer owns the course.")
)

// LifecycleStarted is the 202 of archive and delete.
type LifecycleStarted struct {
	WorkflowID     string
	AlreadyRunning bool
}

// Archive is POST /courses/{id}/archive (sequence doc, flow 15).
func (s *Service) Archive(ctx context.Context, caller Caller, id uuid.UUID) (LifecycleStarted, error) {
	return s.startLifecycle(ctx, caller, id, false)
}

// Delete is DELETE /courses/{id} (flow 17): refused while another course lists
// it as a prerequisite.
func (s *Service) Delete(ctx context.Context, caller Caller, id uuid.UUID) (LifecycleStarted, error) {
	return s.startLifecycle(ctx, caller, id, true)
}

// startLifecycle claims lifecycle_workflow_id (only if empty) in one
// transaction with the course row locked, then starts the run. A run already
// holding the course is started again (which joins it, or starts it if the
// API died between claim and start) when it is the same kind; another kind is
// a 409.
func (s *Service) startLifecycle(ctx context.Context, caller Caller, id uuid.UUID, del bool) (LifecycleStarted, error) {
	if s.pub.Lifecycle == nil {
		return LifecycleStarted{}, apperrors.ErrUnavailable
	}
	var out LifecycleStarted
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		c, err := s.owned(ctx, repo, caller, id, true)
		if err != nil {
			return err
		}
		if c.LifecycleWorkflowID != nil {
			name, _, ok := courseflow.InputFromWorkflowID(id, *c.LifecycleWorkflowID)
			if !ok || (name == courseflow.DeleteWorkflowName) != del {
				return errLifecycleRunning
			}
			out = LifecycleStarted{WorkflowID: *c.LifecycleWorkflowID, AlreadyRunning: true}
			return nil
		}
		if !del && c.Archived() {
			return domain.ErrCourseArchived
		}
		if del {
			used, err := repo.IsPrerequisite(ctx, id)
			if err != nil {
				return err
			}
			if used {
				return errIsPrerequisite
			}
			out.WorkflowID = courseflow.DeleteWorkflowID(id, uuid.Must(uuid.NewV7()))
		} else {
			out.WorkflowID = courseflow.ArchiveWorkflowID(id, uuid.Must(uuid.NewV7()))
		}
		ok, err := repo.ClaimLifecycle(ctx, id, out.WorkflowID)
		if err != nil {
			return err
		}
		if !ok {
			return errLifecycleRunning
		}
		return nil
	})
	if err != nil {
		return LifecycleStarted{}, mapErr(err)
	}
	name, in, _ := courseflow.InputFromWorkflowID(id, out.WorkflowID)
	// RetryFailedRuns: a second click on a run that failed, was terminated or
	// timed out starts it anew by its id (a run still going is joined, one that
	// completed is not repeated), as the restart job does.
	if err := s.pub.Lifecycle.Start(ctx, name, out.WorkflowID, in, eventflow.RetryFailedRuns()); err != nil {
		// The claim stays: the start may have reached Temporal and its first
		// step may already have archived the course, so dropping the claim
		// could strand a half-archived course. A second click, or course-worker's
		// restart job, starts the run by its id (joining it if it is there).
		slog.WarnContext(ctx, "lifecycle start failed; the claim stays for a retry or the restart job", slog.String("workflow_id", out.WorkflowID), slog.Any("error", err))
		return LifecycleStarted{}, apperrors.ErrUnavailable.Wrap(err)
	}
	return out, nil
}

// Unarchive is POST /courses/{id}/unarchive (flow 16): one step, waited on.
func (s *Service) Unarchive(ctx context.Context, caller Caller, id uuid.UUID) error {
	if s.pub.Lifecycle == nil {
		return apperrors.ErrUnavailable
	}
	c, err := s.owned(ctx, s.repo, caller, id, false)
	if err != nil {
		return mapErr(err)
	}
	if c.LifecycleWorkflowID != nil {
		return errLifecycleRunning
	}
	if !c.Archived() {
		return errNotArchived
	}
	_, err = s.pub.Lifecycle.Run(ctx, courseflow.UnarchiveWorkflowName, courseflow.UnarchiveWorkflowID(id, uuid.Must(uuid.NewV7())), courseflow.CourseInput{CourseID: id})
	return err
}

// ---- steps ----

// Archived is the archive step's result. Refused means the deciding check
// failed: the claim was cleared and the run ends.
type Archived struct {
	Refused bool   `json:"refused"`
	Reason  string `json:"reason,omitempty"`
}

type archivedResult struct {
	Result Archived              `json:"result"`
	Event  *eventflow.EventInput `json:"event"`
}

// StepArchive is the first step of archive and delete, the deciding one:
// unless a role change started it, it re-reads the instructor's entry (before
// any lock); then under the course's exclusive advisory lock and the course
// row lock it checks the run still holds the course, refuses a delete of a
// course another course requires, and sets archived_at (course_archived, with
// a fresh event id per run). A refusal clears the claim.
//
// The decision is stored per workflow id (step.Flow.PerWorkflow): a run of
// the same id started again (the restart job, a second click) gets the stored
// decision and the same course_archived event, and never decides twice. Every
// first decision checks, also when the course was archived before the click
// (a delete of an archived course).
func (s *Service) StepArchive(ctx context.Context, f step.Flow, in courseflow.LifecycleInput) (Archived, *eventflow.EventInput, error) {
	f = f.PerWorkflow("")
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (archivedResult, error) {
		repo := s.repo.WithTx(tx)
		owner, err := repo.Course(ctx, in.CourseID)
		if errors.Is(err, courserepo.ErrNotFound) {
			return archivedResult{}, domain.ErrCourseNotFound
		}
		if err != nil {
			return archivedResult{}, err
		}
		var refusal string
		if !in.BySystem {
			if err := s.instructorMayPublish(ctx, owner.InstructorID); errors.Is(err, errNotAuthorized) {
				refusal = "the instructor may no longer change this course"
			} else if err != nil {
				return archivedResult{}, err
			}
		}
		if err := repo.TakeCourseAdvisoryLock(ctx, in.CourseID, true); err != nil {
			return archivedResult{}, err
		}
		c, err := repo.LockCourse(ctx, in.CourseID)
		if err != nil {
			return archivedResult{}, err
		}
		if c.LifecycleWorkflowID == nil || *c.LifecycleWorkflowID != f.WorkflowID {
			return archivedResult{}, errLifecycleLost
		}
		if refusal == "" && in.Delete {
			used, err := repo.IsPrerequisite(ctx, in.CourseID)
			if err != nil {
				return archivedResult{}, err
			}
			if used {
				refusal = "another course lists this course as a prerequisite"
			}
		}
		if refusal != "" {
			return archivedResult{Result: Archived{Refused: true, Reason: refusal}}, repo.EndLifecycle(ctx, in.CourseID, f.WorkflowID)
		}
		if !c.Archived() {
			if err := repo.SetArchived(ctx, in.CourseID, true); err != nil {
				return archivedResult{}, err
			}
		}
		ev, err := f.Event(ctx, tx, EventCourseArchived, AggregateCourse, in.CourseID, map[string]any{"course_id": in.CourseID}, nil)
		if err != nil {
			return archivedResult{}, err
		}
		return archivedResult{Event: &ev}, nil
	})
	return res.Result, res.Event, mapErr(err)
}

// StepEndLifecycle clears the run's claim (the archive's last step).
func (s *Service) StepEndLifecycle(ctx context.Context, f step.Flow, in courseflow.CourseInput) error {
	return mapErr(s.repo.EndLifecycle(ctx, in.CourseID, f.WorkflowID))
}

type eventResult struct {
	Event *eventflow.EventInput `json:"event"`
}

// StepUnarchive is the unarchive step (its own deciding step): it re-reads the
// instructor's entry, then under the course's exclusive advisory lock refuses
// while a lifecycle run holds the course, clears archived_at and describes
// course_unarchived. Students withdrawn by the archive stay withdrawn.
func (s *Service) StepUnarchive(ctx context.Context, f step.Flow, in courseflow.CourseInput) (*eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (eventResult, error) {
		repo := s.repo.WithTx(tx)
		owner, err := repo.Course(ctx, in.CourseID)
		if errors.Is(err, courserepo.ErrNotFound) {
			return eventResult{}, domain.ErrCourseNotFound
		}
		if err != nil {
			return eventResult{}, err
		}
		if err := s.instructorMayPublish(ctx, owner.InstructorID); err != nil {
			return eventResult{}, err
		}
		if err := repo.TakeCourseAdvisoryLock(ctx, in.CourseID, true); err != nil {
			return eventResult{}, err
		}
		c, err := repo.LockCourse(ctx, in.CourseID)
		if err != nil {
			return eventResult{}, err
		}
		if c.LifecycleWorkflowID != nil {
			return eventResult{}, errLifecycleRunning
		}
		if !c.Archived() {
			return eventResult{}, errNotArchived
		}
		if err := repo.SetArchived(ctx, in.CourseID, false); err != nil {
			return eventResult{}, err
		}
		ev, err := f.Event(ctx, tx, EventCourseUnarchived, AggregateCourse, in.CourseID, map[string]any{"course_id": in.CourseID}, nil)
		if err != nil {
			return eventResult{}, err
		}
		return eventResult{Event: &ev}, nil
	})
	return res.Event, mapErr(err)
}

// StepDeleteCourse deletes the course row (its versions, modules and lessons
// go with it; certificates stay) once its enrollments are gone, and describes
// course_deleted. Its result is stored per workflow id, like the archive
// step's.
func (s *Service) StepDeleteCourse(ctx context.Context, f step.Flow, in courseflow.CourseInput) (*eventflow.EventInput, error) {
	f = f.PerWorkflow("")
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (eventResult, error) {
		repo := s.repo.WithTx(tx)
		if err := repo.TakeCourseAdvisoryLock(ctx, in.CourseID, true); err != nil {
			return eventResult{}, err
		}
		c, err := repo.LockCourse(ctx, in.CourseID)
		if err != nil {
			return eventResult{}, err
		}
		if c.LifecycleWorkflowID == nil || *c.LifecycleWorkflowID != f.WorkflowID {
			return eventResult{}, errLifecycleLost
		}
		if err := repo.DeleteCourse(ctx, in.CourseID); err != nil {
			return eventResult{}, err
		}
		ev, err := f.Event(ctx, tx, EventCourseDeleted, AggregateCourse, in.CourseID, map[string]any{"course_id": in.CourseID}, nil)
		if err != nil {
			return eventResult{}, err
		}
		return eventResult{Event: &ev}, nil
	})
	if errors.Is(err, courserepo.ErrNotFound) {
		return nil, errLifecycleLost
	}
	return res.Event, mapErr(err)
}

// StepDeleteFiles removes every object under the course's prefix. It runs
// after the course row is gone, so nothing can reference them again.
func (s *Service) StepDeleteFiles(ctx context.Context, in courseflow.CourseInput) error {
	if s.pub.Store == nil {
		return errAssetsUnavailable
	}
	return s.pub.Store.List(ctx, "courses/"+in.CourseID.String()+"/", func(objs []objectstore.Object) (bool, error) {
		keys := make([]string, 0, len(objs))
		for _, o := range objs {
			keys = append(keys, o.Key)
		}
		return true, s.pub.Store.Delete(ctx, keys)
	})
}

// StaleLifecycles lists courses whose lifecycle run was claimed more than
// olderThan ago (the restart job).
func (s *Service) StaleLifecycles(ctx context.Context, olderThan time.Duration, limit int) ([]courserepo.StaleLifecycle, error) {
	return s.repo.StaleLifecycles(ctx, olderThan, limit)
}

// CleanUnusedFiles deletes uploaded objects older than minAge that no lesson
// names (abandoned uploads, replaced assets, files of a deleted course). It
// returns how many it deleted.
//
// The check and the delete of one course's files run in one transaction
// holding the course's advisory lock, its row and its draft row (one lock
// order: advisory lock, course, draft): a lesson edit (draft row) or a new
// draft (course row) that would name one of them waits for the delete, and a
// lesson that committed a name before is seen by the check. A key that names
// no course no lesson can name (ValidateAssetKey), so it needs no lock.
func (s *Service) CleanUnusedFiles(ctx context.Context, minAge time.Duration) (int, error) {
	if s.pub.Store == nil {
		return 0, nil
	}
	cutoff := time.Now().Add(-minAge)
	deleted := 0
	err := s.pub.Store.List(ctx, "courses/", func(objs []objectstore.Object) (bool, error) {
		byCourse := map[uuid.UUID][]string{}
		var courses []uuid.UUID
		for _, o := range objs {
			if !o.LastModified.Before(cutoff) {
				continue
			}
			id, _, _ := ParseAssetKey(o.Key) // uuid.Nil when it names no course
			if _, seen := byCourse[id]; !seen {
				courses = append(courses, id)
			}
			byCourse[id] = append(byCourse[id], o.Key)
		}
		for _, id := range courses {
			n, err := s.cleanCourseFiles(ctx, id, byCourse[id])
			deleted += n
			if err != nil {
				return false, err
			}
		}
		return true, nil
	})
	return deleted, err
}

// cleanCourseFiles deletes those of keys (old files of course id) no lesson
// names, under the course's locks (see CleanUnusedFiles).
func (s *Service) cleanCourseFiles(ctx context.Context, id uuid.UUID, keys []string) (int, error) {
	var drop []string
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		if id != uuid.Nil {
			if err := repo.TakeCourseAdvisoryLock(ctx, id, true); err != nil {
				return err
			}
			if _, err := repo.LockCourse(ctx, id); err != nil && !errors.Is(err, courserepo.ErrNotFound) {
				return err
			}
			if _, err := repo.LockDraft(ctx, id); err != nil && !errors.Is(err, courserepo.ErrNotFound) {
				return err
			}
		}
		used, err := repo.ReferencedAssets(ctx, keys)
		if err != nil {
			return err
		}
		for _, k := range keys {
			if !used[k] {
				drop = append(drop, k)
			}
		}
		if len(drop) == 0 {
			return nil
		}
		return s.pub.Store.Delete(ctx, drop)
	})
	if err != nil {
		return 0, err
	}
	return len(drop), nil
}
