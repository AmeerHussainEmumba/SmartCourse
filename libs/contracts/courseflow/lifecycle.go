package courseflow

import (
	"strings"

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

// ArchiveWorkflowID, UnarchiveWorkflowID and DeleteWorkflowID name a run by
// the course and the request, so archive, unarchive, archive are three runs
// with their own event ids.
func ArchiveWorkflowID(courseID, requestID uuid.UUID) string {
	return "archive-" + courseID.String() + "-" + requestID.String()
}

func UnarchiveWorkflowID(courseID, requestID uuid.UUID) string {
	return "unarchive-" + courseID.String() + "-" + requestID.String()
}

func DeleteWorkflowID(courseID, requestID uuid.UUID) string {
	return "delete-" + courseID.String() + "-" + requestID.String()
}

// SystemArchiveWorkflowID names an archive a role change started (flow 3): the
// restart job must keep BySystem, so the id says it.
func SystemArchiveWorkflowID(courseID, requestID uuid.UUID) string {
	return "archive-" + courseID.String() + "-system-" + requestID.String()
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
	case strings.HasPrefix(workflowID, "archive-"+courseID.String()+"-"):
		return ArchiveWorkflowName, in, true
	}
	return "", LifecycleInput{}, false
}

// LifecycleInput is the input of the archive and delete workflows and of
// their archive step. Delete archives first, refusing a course another course
// lists as a prerequisite. BySystem marks a run started by a role change
// (flow 3), whose first step does not re-check the instructor.
type LifecycleInput struct {
	CourseID uuid.UUID `json:"course_id" binding:"required"`
	Delete   bool      `json:"delete"`
	BySystem bool      `json:"by_system"`
	// Phase and the cursor survive a continue-as-new.
	Phase int `json:"phase"`
}

// BatchInput is a batch step: the course and the withdrawal reason.
type BatchInput struct {
	CourseID uuid.UUID `json:"course_id" binding:"required"`
	Reason   string    `json:"reason"`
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
// instructor's live courses are archived by the system.
const (
	ActivityWithdrawStudent         = "WithdrawStudentBatch"
	ActivityClaimInstructorArchives = "ClaimInstructorArchives"

	PathWithdrawStudent         = "/internal/v1/users/withdraw-batch"
	PathClaimInstructorArchives = "/internal/v1/users/claim-archives"

	// Withdrawal reasons of a role change.
	ReasonSuspended   = "suspended"
	ReasonUserDeleted = "user_deleted"
)

// StudentBatchInput withdraws a batch of the user's active enrollments.
type StudentBatchInput struct {
	StudentID uuid.UUID `json:"student_id" binding:"required"`
	Reason    string    `json:"reason" binding:"required"`
}

// ClaimArchivesInput claims the user's live courses for system archives
// named by the role change's workflow (so a retried claim names the same runs).
type ClaimArchivesInput struct {
	InstructorID       uuid.UUID `json:"instructor_id" binding:"required"`
	RoleChangeWorkflow string    `json:"role_change_workflow" binding:"required"`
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
	// Stopped: the user is active again (reactivated); nothing was claimed.
	Stopped bool `json:"stopped"`
}

// SystemArchiveRequest is the request id of the system archives a role change
// starts: derived from its workflow id, so it is the same on every retry.
func SystemArchiveRequest(roleChangeWorkflow string) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("smartcourse:role-change:"+roleChangeWorkflow))
}
