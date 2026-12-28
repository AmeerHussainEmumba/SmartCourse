package courseflow

import (
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// The course lifecycle (sequence doc, flows 15 to 17): archive, unarchive and
// delete. Archive and delete hold courses.lifecycle_workflow_id while they run
// and work in batches of LifecycleBatch.
const (
	ArchiveWorkflowName   = "ArchiveCourseWorkflow"
	UnarchiveWorkflowName = "UnarchiveCourseWorkflow"
	DeleteWorkflowName    = "DeleteCourseWorkflow"

	ActivityArchiveCourse     = "ArchiveCourse"
	ActivityWithdrawBatch     = "WithdrawCourseBatch"
	ActivityDeleteEnrollments = "DeleteEnrollmentsBatch"
	ActivityDeleteCourse      = "DeleteCourse"
	ActivityDeleteFiles       = "DeleteCourseFiles"
	ActivityEndLifecycle      = "EndLifecycle"
	ActivityUnarchiveCourse   = "UnarchiveCourse"

	PathArchiveCourse     = "/internal/v1/lifecycle/archive"
	PathWithdrawBatch     = "/internal/v1/lifecycle/withdraw-batch"
	PathDeleteEnrollments = "/internal/v1/lifecycle/delete-enrollments"
	PathDeleteCourse      = "/internal/v1/lifecycle/delete-course"
	PathDeleteFiles       = "/internal/v1/lifecycle/delete-files"
	PathEndLifecycle      = "/internal/v1/lifecycle/end"
	PathUnarchiveCourse   = "/internal/v1/lifecycle/unarchive"

	// LifecycleBatch is how many enrollments one batch step handles.
	LifecycleBatch = 500
)

// Withdrawal reasons of the lifecycle.
const (
	ReasonArchived = "archived"
	ReasonDeleted  = "deleted"
)

// ArchiveWorkflowID and DeleteWorkflowID name a run by the course and the
// request, so archive, unarchive, archive are three runs with their own event
// ids.
func ArchiveWorkflowID(courseID, requestID uuid.UUID) string {
	return "archive-" + courseID.String() + "-" + requestID.String()
}

// UnarchiveWorkflowID names the unarchive of one archived period of a course:
// the course and its archived_at (Unix microseconds, Postgres's precision). So
// GET /courses/{id} finds the run from the course row alone, a second click
// joins it, and the next archive (a new archived_at) gets a new id and its own
// event ids. course-api starts it with eventflow.RetryFailedRuns, so a click
// after a refusal runs again.
func UnarchiveWorkflowID(courseID uuid.UUID, archivedAt time.Time) string {
	return "unarchive-" + courseID.String() + "-" + strconv.FormatInt(archivedAt.UnixMicro(), 10)
}

func DeleteWorkflowID(courseID, requestID uuid.UUID) string {
	return "delete-" + courseID.String() + "-" + requestID.String()
}

// SystemArchiveWorkflowID names an archive a role change started (flow 3): the
// restart job must keep BySystem, so the id says it.
func SystemArchiveWorkflowID(courseID, requestID uuid.UUID) string {
	return "archive-" + courseID.String() + "-system-" + requestID.String()
}

// DemotionArchiveWorkflowID names an archive a demotion started (an active
// instructor whose role changed to another): a system archive that also marks
// the course archived by the demotion (courses.archive_cause), so a later
// promotion back to instructor unarchives it. The id says it, for the restart
// job.
func DemotionArchiveWorkflowID(courseID, requestID uuid.UUID) string {
	return "archive-" + courseID.String() + "-demoted-" + requestID.String()
}

// InputFromWorkflowID rebuilds a lifecycle run's input from its id, for the
// job that restarts stopped runs. ok is false for an id of another kind.
func InputFromWorkflowID(courseID uuid.UUID, workflowID string) (name string, in LifecycleInput, ok bool) {
	in = LifecycleInput{CourseID: courseID}
	switch {
	case strings.HasPrefix(workflowID, "delete-"+courseID.String()+"-"):
		in.Delete = true
		return DeleteWorkflowName, in, true
	case strings.HasPrefix(workflowID, "archive-"+courseID.String()+"-system-"):
		in.BySystem = true
		return ArchiveWorkflowName, in, true
	case strings.HasPrefix(workflowID, "archive-"+courseID.String()+"-demoted-"):
		in.BySystem, in.Demoted = true, true
		return ArchiveWorkflowName, in, true
	case strings.HasPrefix(workflowID, "archive-"+courseID.String()+"-"):
		return ArchiveWorkflowName, in, true
	}
	return "", LifecycleInput{}, false
}

// LifecycleInput is the input of the archive and delete workflows and of
// their archive step. Delete archives first, refusing a course another course
// lists as a prerequisite. BySystem marks a run started by a role change
// (flow 3), whose first step does not re-check the instructor; Demoted (with
// BySystem) one started by a demotion, which records archive_cause demoted.
type LifecycleInput struct {
	CourseID uuid.UUID `json:"course_id" binding:"required"`
	Delete   bool      `json:"delete"`
	BySystem bool      `json:"by_system"`
	Demoted  bool      `json:"demoted,omitempty"`
	// Phase and Batch (the number of the next batch of the phase) survive a
	// continue-as-new. A restarted run starts again from zero.
	Phase int `json:"phase"`
	Batch int `json:"batch"`
}

// BatchInput is a batch step: the course, the withdrawal reason and the
// batch's number within its phase (0, 1, ...). The step stores its result per
// workflow id and batch number, so a restarted run that replays batch n gets
// batch n's stored result and events, not a new batch.
type BatchInput struct {
	CourseID uuid.UUID `json:"course_id" binding:"required"`
	Reason   string    `json:"reason"`
	Batch    int       `json:"batch"`
}

// Batch is a batch step's result: More says another batch has work; Stopped
// that the step found nothing to do because the user is active again.
type Batch struct {
	Done    int  `json:"done"`
	More    bool `json:"more"`
	Stopped bool `json:"stopped,omitempty"`
}

// CourseInput names a course (the delete, files, end and unarchive steps).
type CourseInput struct {
	CourseID uuid.UUID `json:"course_id" binding:"required"`
}

// The course steps of identity's role change (sequence doc, flow 3): a user
// suspended or deleted has their active enrollments withdrawn, and an
// instructor's live courses are archived by the system. An active instructor
// whose role changes to another has their live courses archived the same way
// (marked archived by the demotion, DR-036), and a user who becomes an active
// instructor again has those courses unarchived.
const (
	ActivityWithdrawStudent         = "WithdrawStudentBatch"
	ActivityClaimInstructorArchives = "ClaimInstructorArchives"
	ActivityUnarchiveDemoted        = "UnarchiveDemotedCourses"
	ActivityRecordRoleChange        = "RecordRoleChange"

	PathWithdrawStudent         = "/internal/v1/users/withdraw-batch"
	PathClaimInstructorArchives = "/internal/v1/users/claim-archives"
	PathUnarchiveDemoted        = "/internal/v1/users/unarchive-demoted"
	PathRecordRoleChange        = "/internal/v1/users/record-role-change"

	// ArchiveCauseDemoted is courses.archive_cause of a course a demotion
	// archived (NULL for every other archive).
	ArchiveCauseDemoted = "demoted"

	// Withdrawal reasons of a role change.
	ReasonSuspended   = "suspended"
	ReasonUserDeleted = "user_deleted"
)

// Every role-change course step carries Seq, the user's event seq of the role
// change it runs for (identity's event_seq of user_role_changed). The step
// first records it as the user's newest role change on the course side and
// stops (Stopped) when a newer one is recorded already, so a role change whose
// course side starts late cannot undo a newer change's.

// StudentBatchInput withdraws a batch of the user's active enrollments.
type StudentBatchInput struct {
	StudentID uuid.UUID `json:"student_id" binding:"required"`
	Reason    string    `json:"reason" binding:"required"`
	Seq       int64     `json:"seq"`
}

// ClaimArchivesInput claims the user's live courses for system archives
// named by the role change's workflow (so a retried claim names the same runs).
// Demoted claims for a demotion: the archives are DemotionArchiveWorkflowID
// runs, and the step stops only when the user is an active instructor again
// (a suspension's claim stops when the user is active again).
type ClaimArchivesInput struct {
	InstructorID       uuid.UUID `json:"instructor_id" binding:"required"`
	RoleChangeWorkflow string    `json:"role_change_workflow" binding:"required"`
	Demoted            bool      `json:"demoted,omitempty"`
	Seq                int64     `json:"seq"`
}

// ClaimedArchive is a course the step claimed and the archive run to start.
type ClaimedArchive struct {
	CourseID   uuid.UUID `json:"course_id"`
	WorkflowID string    `json:"workflow_id"`
}

// ClaimedArchives is the claim step's result. Waiting counts live courses held
// by another run (the instructor's own archive or delete, which may yet be
// refused now that the instructor is suspended): the workflow claims again
// later until none is left.
type ClaimedArchives struct {
	Courses []ClaimedArchive `json:"courses"`
	Waiting int              `json:"waiting"`
	// Stopped: the user is active again (reactivated), or a newer role change
	// is recorded; nothing was claimed.
	Stopped bool `json:"stopped"`
}

// UnarchiveDemotedInput unarchives the courses of a user who is an active
// instructor again that a demotion archived. RoleChangeWorkflow (the
// promotion's workflow id) names the course_unarchived events, so a second
// demote and promote describes new events, not the first cycle's again.
type UnarchiveDemotedInput struct {
	InstructorID       uuid.UUID `json:"instructor_id" binding:"required"`
	RoleChangeWorkflow string    `json:"role_change_workflow" binding:"required"`
	Seq                int64     `json:"seq"`
}

// RoleChangeSeqInput records a role change that asks no course work of its own
// (a reactivation of a user who is not an instructor) as the user's newest on
// the course side, so a late course side of an older change stops.
type RoleChangeSeqInput struct {
	UserID uuid.UUID `json:"user_id" binding:"required"`
	Seq    int64     `json:"seq"`
}

// RoleChangeRecorded is that step's result. Stopped: a newer role change was
// recorded already.
type RoleChangeRecorded struct {
	Stopped bool `json:"stopped"`
}

// UnarchivedDemoted is that step's result (one course_unarchived event per
// course, in the outcome's events). Waiting counts such courses an archive or
// delete still holds (the demotion's own archive, still withdrawing, or a
// delete): the workflow tries again later. Stopped: the user's entry says they
// are not an active instructor (demoted or suspended again), or a newer role
// change is recorded; nothing was unarchived.
//
// Released counts courses a demotion's archive had claimed but not yet
// archived: the claim was cleared and the course stays live (that archive ends
// having changed nothing).
type UnarchivedDemoted struct {
	Done     int  `json:"done"`
	Waiting  int  `json:"waiting"`
	Released int  `json:"released,omitempty"`
	Stopped  bool `json:"stopped"`
}

// SystemArchiveRequest is the request id of the system archives a role change
// starts: derived from its workflow id, so it is the same on every retry.
func SystemArchiveRequest(roleChangeWorkflow string) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("smartcourse:role-change:"+roleChangeWorkflow))
}
