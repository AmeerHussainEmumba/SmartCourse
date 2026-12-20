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

// Batch is a batch step's result: More says another batch has work.
type Batch struct {
	Done int  `json:"done"`
	More bool `json:"more"`
}

// CourseInput names a course (the delete, files, end and unarchive steps).
type CourseInput struct {
	CourseID uuid.UUID `json:"course_id" binding:"required"`
}
