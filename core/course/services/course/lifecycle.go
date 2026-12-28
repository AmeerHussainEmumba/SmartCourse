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
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/rolechange"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/services/flowstate"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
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

// FlowRunner starts the lifecycle flows (archive, delete, unarchive) without
// waiting and looks up the unarchive for the owner's view (GET /courses/{id});
// eventflow.TemporalRunner is one.
type FlowRunner = eventflow.Async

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

// ActionUnarchive names the unarchive in the owner's view (LastRequest).
const ActionUnarchive = "unarchive"

// Unarchive is POST /courses/{id}/unarchive (flow 16): the owner,
// no archive or delete running, the course archived (409s at once); then the
// unarchive step's workflow starts and the call returns its id without
// waiting. The id names the course and its archived_at
// (courseflow.UnarchiveWorkflowID), so a second click joins the run and the
// owner's view finds it: archived until it commits, the refusal as
// LastRequest.
func (s *Service) Unarchive(ctx context.Context, caller Caller, id uuid.UUID) (LifecycleStarted, error) {
	if s.pub.Lifecycle == nil {
		return LifecycleStarted{}, apperrors.ErrUnavailable
	}
	c, err := s.owned(ctx, s.repo, caller, id, false)
	if err != nil {
		return LifecycleStarted{}, mapErr(err)
	}
	if c.LifecycleWorkflowID != nil {
		return LifecycleStarted{}, errLifecycleRunning
	}
	if !c.Archived() {
		return LifecycleStarted{}, errNotArchived
	}
	out := LifecycleStarted{WorkflowID: courseflow.UnarchiveWorkflowID(id, *c.ArchivedAt)}
	if err := s.pub.Lifecycle.Start(ctx, courseflow.UnarchiveWorkflowName, out.WorkflowID, courseflow.CourseInput{CourseID: id}, eventflow.RetryFailedRuns()); err != nil {
		return LifecycleStarted{}, err
	}
	return out, nil
}

// unarchiveRequest is the unarchive of the archived course c as the owner's
// view shows it: pending while it runs, its refusal; nil when there is none
// (or it completed: then the course is no longer archived).
func (s *Service) unarchiveRequest(ctx context.Context, c domain.Course) *domain.Request {
	if c.ArchivedAt == nil || s.pub.Lifecycle == nil {
		return nil
	}
	req, _ := flowstate.Of(ctx, s.pub.Lifecycle, ActionUnarchive, courseflow.UnarchiveWorkflowID(c.ID, *c.ArchivedAt))
	return req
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
			cause := ""
			if in.Demoted {
				cause = courseflow.ArchiveCauseDemoted
			}
			if err := repo.SetArchived(ctx, in.CourseID, true, cause); err != nil {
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
		if err := repo.SetArchived(ctx, in.CourseID, false, ""); err != nil {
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

// StepClaimInstructorArchives is the role change's course step for an
// instructor suspended, deleted or demoted (flow 3, DR-036): it claims each of
// their live courses for a system archive (only if no archive or delete holds
// it; such a course is skipped) and lists the runs to start. Courses are
// locked in id order. The role change was the deciding step, so the archives
// skip the instructor check. A demotion's archives (in.Demoted) mark the
// course archive_cause demoted. A newer role change of the user recorded
// already (in.Seq older) stops the step.
func (s *Service) StepClaimInstructorArchives(ctx context.Context, f step.Flow, in courseflow.ClaimArchivesInput) (courseflow.ClaimedArchives, error) {
	return step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (courseflow.ClaimedArchives, error) {
		cur, err := rolechange.Current(ctx, tx, in.InstructorID, in.Seq)
		if err != nil {
			return courseflow.ClaimedArchives{}, err
		}
		if !cur {
			return courseflow.ClaimedArchives{Stopped: true}, nil
		}
		// A suspension's claim stops once the user is active again; a
		// demotion's once they are an active instructor again.
		u, found, err := s.userEntry(ctx, in.InstructorID)
		if err != nil {
			return courseflow.ClaimedArchives{}, err
		}
		if found && u.Status == "active" && (!in.Demoted || u.Role == "instructor") {
			return courseflow.ClaimedArchives{Stopped: true}, nil
		}
		repo := s.repo.WithTx(tx)
		ids, err := repo.LiveCoursesOf(ctx, in.InstructorID)
		if err != nil {
			return courseflow.ClaimedArchives{}, err
		}
		request := courseflow.SystemArchiveRequest(in.RoleChangeWorkflow)
		out := courseflow.ClaimedArchives{Courses: []courseflow.ClaimedArchive{}}
		for _, id := range ids {
			if err := repo.TakeCourseAdvisoryLock(ctx, id, false); err != nil {
				return courseflow.ClaimedArchives{}, err
			}
			c, err := repo.LockCourse(ctx, id)
			if errors.Is(err, courserepo.ErrNotFound) {
				continue
			}
			if err != nil {
				return courseflow.ClaimedArchives{}, err
			}
			// Read again under the lock: archived, unpublished or handed on
			// since the list is not ours to archive.
			if c.Archived() || c.FirstPublishedAt == nil || c.InstructorID != in.InstructorID {
				continue
			}
			wf := courseflow.SystemArchiveWorkflowID(id, request)
			if in.Demoted {
				wf = courseflow.DemotionArchiveWorkflowID(id, request)
			}
			if c.LifecycleWorkflowID != nil && *c.LifecycleWorkflowID == wf {
				continue // claimed by an earlier attempt of this role change; its archive runs
			}
			ok, err := repo.ClaimLifecycle(ctx, id, wf)
			if err != nil {
				return courseflow.ClaimedArchives{}, err
			}
			if ok {
				out.Courses = append(out.Courses, courseflow.ClaimedArchive{CourseID: id, WorkflowID: wf})
			} else {
				out.Waiting++
			}
		}
		return out, nil
	})
}

// StepUnarchiveDemoted is the course step of a user who became an active
// instructor again (DR-036): it unarchives each of their courses a demotion
// archived (archive_cause demoted) and describes course_unarchived for each,
// as the owner's unarchive does (students withdrawn by the archive stay
// withdrawn). The role change was the deciding step, so the instructor's entry
// is not required; an entry that says the user is not an active instructor
// (demoted or suspended again since), or a newer role change recorded already
// (in.Seq older), stops the step. Each course is locked as unarchive locks it
// (the advisory lock exclusively, then the row), in id order. A course a
// demotion's archive has claimed but not yet archived is let go (the claim is
// cleared, so that archive's first step finds it lost and changes nothing);
// one an archive or delete holds otherwise (the demotion's own archive, still
// withdrawing) is counted as waiting, as unarchive refuses it. Each
// course_unarchived is named by the course and the promotion
// (in.RoleChangeWorkflow), so every demote and promote cycle has its own.
func (s *Service) StepUnarchiveDemoted(ctx context.Context, f step.Flow, in courseflow.UnarchiveDemotedInput) (courseflow.UnarchivedDemoted, []eventflow.EventInput, error) {
	type result struct {
		Result courseflow.UnarchivedDemoted `json:"result"`
		Events []eventflow.EventInput       `json:"events"`
	}
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (result, error) {
		cur, err := rolechange.Current(ctx, tx, in.InstructorID, in.Seq)
		if err != nil {
			return result{}, err
		}
		if !cur {
			return result{Result: courseflow.UnarchivedDemoted{Stopped: true}}, nil
		}
		u, found, err := s.userEntry(ctx, in.InstructorID)
		if err != nil {
			return result{}, err
		}
		if found && (u.Role != "instructor" || u.Status != "active") {
			return result{Result: courseflow.UnarchivedDemoted{Stopped: true}}, nil
		}
		repo := s.repo.WithTx(tx)
		ids, err := repo.DemotionArchivedOf(ctx, in.InstructorID)
		if err != nil {
			return result{}, err
		}
		out := result{Events: []eventflow.EventInput{}}
		for _, id := range ids {
			if err := repo.TakeCourseAdvisoryLock(ctx, id, true); err != nil {
				return result{}, err
			}
			c, err := repo.LockCourse(ctx, id)
			if errors.Is(err, courserepo.ErrNotFound) {
				continue
			}
			if err != nil {
				return result{}, err
			}
			// Read again under the lock: a course handed on, unarchived or no
			// longer the demotion's since the list is not ours to unarchive.
			demoted := c.ArchiveCause != nil && *c.ArchiveCause == courseflow.ArchiveCauseDemoted
			if c.LifecycleWorkflowID != nil {
				_, run, _ := courseflow.InputFromWorkflowID(id, *c.LifecycleWorkflowID)
				demoted = demoted || run.Demoted
			}
			if c.InstructorID != in.InstructorID || !demoted {
				continue
			}
			if c.LifecycleWorkflowID != nil {
				// Claimed by a demotion's archive that has not archived it yet:
				// the promotion is newer, so the claim goes and the course stays
				// live (its students stay enrolled); the archive's first step
				// finds the course lost and ends having changed nothing.
				if _, run, _ := courseflow.InputFromWorkflowID(id, *c.LifecycleWorkflowID); run.Demoted && !c.Archived() {
					if err := repo.EndLifecycle(ctx, id, *c.LifecycleWorkflowID); err != nil {
						return result{}, err
					}
					out.Result.Released++
					continue
				}
				// Held otherwise: by the demotion's archive, which archived it
				// and is withdrawing, or by a delete. Unarchive refuses while a
				// run holds the course; this step counts it, and the workflow
				// tries again.
				out.Result.Waiting++
				continue
			}
			if err := repo.SetArchived(ctx, id, false, ""); err != nil {
				return result{}, err
			}
			ev, err := f.EventAbout(ctx, tx, EventCourseUnarchived, AggregateCourse, id, unarchiveSubject(id, in.RoleChangeWorkflow), map[string]any{"course_id": id}, nil)
			if err != nil {
				return result{}, err
			}
			out.Events = append(out.Events, ev)
			out.Result.Done++
		}
		return out, nil
	})
	return res.Result, res.Events, mapErr(err)
}

// unarchiveSubject names a demoted course's course_unarchived by the course and
// the promotion: the course-side workflow id is the user's (one per user), so
// without the promotion a second demote and promote cycle would describe the
// first cycle's event id again, which consumers keyed by event id would drop.
func unarchiveSubject(courseID uuid.UUID, roleChangeWorkflow string) uuid.UUID {
	return uuid.NewSHA1(courseID, []byte("unarchive-demoted:"+roleChangeWorkflow))
}

// StepRecordRoleChange is the course step of a role change that asks no course
// work of its own (a reactivation of a user who is not an instructor): it
// records the change as the user's newest, so a late course side of an older
// change (a suspension whose workflow stalled) stops instead of withdrawing the
// active user's enrollments. Stopped: a newer change was recorded already.
func (s *Service) StepRecordRoleChange(ctx context.Context, f step.Flow, in courseflow.RoleChangeSeqInput) (courseflow.RoleChangeRecorded, error) {
	return step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (courseflow.RoleChangeRecorded, error) {
		cur, err := rolechange.Current(ctx, tx, in.UserID, in.Seq)
		return courseflow.RoleChangeRecorded{Stopped: !cur}, err
	})
}

// userEntry reads the user's authorization entry (found is false when there
// is none: a role change deleted it and the user has made no request since).
// Without entries configured, there is none.
func (s *Service) userEntry(ctx context.Context, userID uuid.UUID) (auth.UserEntry, bool, error) {
	if s.pub.Entries == nil {
		return auth.UserEntry{}, false, nil
	}
	return s.pub.Entries.ReadUser(ctx, userID)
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
