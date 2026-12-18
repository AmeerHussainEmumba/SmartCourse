package activities

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// Course holds the course flows' activities: each is one HTTP call to a step
// on course's internal API.
type Course struct {
	course *internalapi.Client
}

// NewCourse returns the activities over course's internal API client.
func NewCourse(c *internalapi.Client) *Course { return &Course{course: c} }

func (a *Course) call(ctx context.Context, path string, in any) (eventflow.Outcome, error) {
	var out eventflow.Outcome
	if err := a.course.Call(ctx, path, in, &out); err != nil {
		return eventflow.Outcome{}, err
	}
	return out, nil
}

// Enroll is the enroll step.
func (a *Course) Enroll(ctx context.Context, in courseflow.EnrollInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathEnroll, in)
}

// Withdraw is the withdraw step.
func (a *Course) Withdraw(ctx context.Context, in courseflow.WithdrawInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathWithdraw, in)
}

// CompleteCourse is the completion step.
func (a *Course) CompleteCourse(ctx context.Context, in courseflow.CompleteInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathCompleteCourse, in)
}

// Recheck is one batch of the recheck.
func (a *Course) Recheck(ctx context.Context, in courseflow.RecheckInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathRecheck, in)
}

// ArchiveCourse is the lifecycle's first, deciding step.
func (a *Course) ArchiveCourse(ctx context.Context, in courseflow.LifecycleInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathArchiveCourse, in)
}

// WithdrawBatch withdraws a batch of the course's students.
func (a *Course) WithdrawBatch(ctx context.Context, in courseflow.BatchInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathWithdrawBatch, in)
}

// DeleteEnrollments deletes a batch of the course's enrollments.
func (a *Course) DeleteEnrollments(ctx context.Context, in courseflow.BatchInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathDeleteEnrollments, in)
}

// DeleteCourse deletes the course row.
func (a *Course) DeleteCourse(ctx context.Context, in courseflow.CourseInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathDeleteCourse, in)
}

// DeleteFiles deletes the course's files.
func (a *Course) DeleteFiles(ctx context.Context, in courseflow.CourseInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathDeleteFiles, in)
}

// EndLifecycle clears the course's lifecycle claim.
func (a *Course) EndLifecycle(ctx context.Context, in courseflow.CourseInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathEndLifecycle, in)
}

// DeleteCategory is an admin's category delete, its deciding step.
func (a *Course) DeleteCategory(ctx context.Context, in courseflow.DeleteCategoryInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathDeleteCategory, in)
}

// UnarchiveCourse is the unarchive step.
func (a *Course) UnarchiveCourse(ctx context.Context, in courseflow.CourseInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathUnarchiveCourse, in)
}

// WithdrawStudent withdraws a batch of a suspended or deleted user's
// enrollments (the role change's course step).
func (a *Course) WithdrawStudent(ctx context.Context, in courseflow.StudentBatchInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathWithdrawStudent, in)
}

// ClaimInstructorArchives claims a suspended, deleted or demoted
// instructor's live courses for system archives.
func (a *Course) ClaimInstructorArchives(ctx context.Context, in courseflow.ClaimArchivesInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathClaimInstructorArchives, in)
}

// RecordRoleChange records a role change that asks no course work of its own
// (a reactivation of a user who is not an instructor) as the user's newest.
func (a *Course) RecordRoleChange(ctx context.Context, in courseflow.RoleChangeSeqInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathRecordRoleChange, in)
}

// UnarchiveDemoted unarchives the courses a demotion archived, for a user who
// is an active instructor again.
func (a *Course) UnarchiveDemoted(ctx context.Context, in courseflow.UnarchiveDemotedInput) (eventflow.Outcome, error) {
	return a.call(ctx, courseflow.PathUnarchiveDemoted, in)
}
