package identity

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"

	"go.temporal.io/sdk/workflow"

	courseflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	identityflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Registry is the part of a Temporal worker Register needs.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers every workflow of this package under its contract name.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(ActivateUserWorkflow, workflow.RegisterOptions{Name: identityflow.ActivateWorkflowName})
	r.RegisterWorkflowWithOptions(ChangeRoleWorkflow, workflow.RegisterOptions{Name: identityflow.RoleChangeWorkflowName})
	r.RegisterWorkflowWithOptions(BootstrapAdminWorkflow, workflow.RegisterOptions{Name: identityflow.BootstrapAdminWorkflowName})
	r.RegisterWorkflowWithOptions(CourseStepsWorkflow, workflow.RegisterOptions{Name: CourseStepsWorkflowName})
}

// ActivateUserWorkflow completes a registration: the API has saved the user as
// pending (with its email-verification token) and started this workflow with the
// user id alone. ActivateUser moves the user to active and returns
// identity.user_registered, which is handed to a detached publish. Nobody waits on
// it: the sweeper starts it again for a user that stays pending.
func ActivateUserWorkflow(ctx workflow.Context, in identityflow.ActivateInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, identityflow.ActivityActivateUser, in)
}

// ChangeRoleWorkflow runs the ChangeRole step, the deciding step: identity locks
// the admins and the user, deletes the user's authorization entry (confirmed by
// the standby), commits the new role and status and describes
// identity.user_role_changed. No entry is written: the next request rebuilds it
// under the lock (sequence doc, flow 3). Freeing a suspended or deleted
// student's seats and archiving an instructor's live courses follow in a later
// part of the redesign build.
func ChangeRoleWorkflow(ctx workflow.Context, in identityflow.RoleChangeInput) (json.RawMessage, error) {
	raw, err := eventflow.Change(ctx, identityflow.ActivityChangeRole, in)
	if err != nil {
		return nil, err
	}
	var res identityflow.RoleChanged
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, err
	}
	if !res.Changed || (res.Status != "suspended" && res.Status != "deleted") {
		return raw, nil
	}
	// The course side runs in a detached child, so the admin's request is
	// answered once the role is committed, not after every batch.
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        "role-change-courses-" + workflow.GetInfo(ctx).WorkflowExecution.ID,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
	})
	steps := CourseStepsInput{
		UserID: in.TargetUserID, Status: res.Status, Instructor: res.PreviousRole == "instructor" || res.Role == "instructor",
		RoleChangeWorkflow: workflow.GetInfo(ctx).WorkflowExecution.ID,
	}
	if err := workflow.ExecuteChildWorkflow(cctx, CourseStepsWorkflowName, steps).GetChildWorkflowExecution().Get(ctx, nil); err != nil {
		return nil, err
	}
	return raw, nil
}

// CourseStepsWorkflowName is the course side of a role change that suspends or
// deletes a user.
const CourseStepsWorkflowName = "RoleChangeCourseStepsWorkflow"

// CourseTaskQueue is the queue the system archives start on (the course
// workers'); the worker sets it at start-up from its configuration.
var CourseTaskQueue = "course-flows"

// CourseStepsInput is the course side's input.
type CourseStepsInput struct {
	UserID             uuid.UUID
	Status             string
	Instructor         bool
	RoleChangeWorkflow string
}

// CourseStepsWorkflow withdraws the user's active enrollments in batches
// (freeing their seats; events published here, in order) and, for an
// instructor, claims their live courses and starts a system archive of each
// (the role change was the deciding step, so the archive skips the instructor
// check). Every step is retried without limit.
func CourseStepsWorkflow(ctx workflow.Context, in CourseStepsInput) error {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute,
			NonRetryableErrorTypes: []string{eventflow.AppErrorType},
		},
	})
	reason := courseflow.ReasonSuspended
	if in.Status == "deleted" {
		reason = courseflow.ReasonUserDeleted
	}
	for {
		var out eventflow.Outcome
		if err := workflow.ExecuteActivity(actx, courseflow.ActivityWithdrawStudent, courseflow.StudentBatchInput{StudentID: in.UserID, Reason: reason}).Get(ctx, &out); err != nil {
			return err
		}
		for _, ev := range out.All() {
			if err := eventflow.Publish(ctx, ev); err != nil {
				return err
			}
		}
		var b courseflow.Batch
		if len(out.Result) > 0 {
			if err := json.Unmarshal(out.Result, &b); err != nil {
				return err
			}
		}
		if !b.More {
			break
		}
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, CourseStepsWorkflow, in)
		}
	}
	if !in.Instructor {
		return nil
	}
	// Claim the live courses; a course another run holds (the instructor's own
	// archive or delete, which may yet be refused) is claimed again a minute
	// later, up to an hour, so no live course of a suspended instructor stays.
	for attempt := 0; attempt < claimAttempts; attempt++ {
		var out eventflow.Outcome
		if err := workflow.ExecuteActivity(actx, courseflow.ActivityClaimInstructorArchives,
			courseflow.ClaimArchivesInput{InstructorID: in.UserID, RoleChangeWorkflow: in.RoleChangeWorkflow}).Get(ctx, &out); err != nil {
			return err
		}
		var claimed courseflow.ClaimedArchives
		if len(out.Result) > 0 {
			if err := json.Unmarshal(out.Result, &claimed); err != nil {
				return err
			}
		}
		startArchives(ctx, claimed.Courses)
		if claimed.Waiting == 0 {
			return nil
		}
		if err := workflow.Sleep(ctx, time.Minute); err != nil {
			return err
		}
	}
	workflow.GetLogger(ctx).Error("live courses of a suspended or deleted instructor are still held by another run", "instructor", in.UserID.String())
	return nil
}

// claimAttempts bounds the re-claims of held courses (one a minute).
const claimAttempts = 60

// startArchives starts a system archive of each claimed course on the course
// queue, detached.
func startArchives(ctx workflow.Context, courses []courseflow.ClaimedArchive) {
	for _, c := range courses {
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: c.WorkflowID, TaskQueue: CourseTaskQueue, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
		})
		f := workflow.ExecuteChildWorkflow(cctx, courseflow.ArchiveWorkflowName, courseflow.LifecycleInput{CourseID: c.CourseID, BySystem: true})
		if err := f.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
			// The claim stays; course-worker's restart job starts the archive.
			workflow.GetLogger(ctx).Error("system archive not started", "course_id", c.CourseID.String(), "error", err)
		}
	}
}

// BootstrapAdminWorkflow activates the first admin (identity.user_activated) and
// makes them an admin with the usual role-change step
// (identity.user_role_changed). The identity-admin CLI saved the user, pending
// and with the password it was given. Both events reach the other services, in
// that order.
func BootstrapAdminWorkflow(ctx workflow.Context, in identityflow.BootstrapInput) (json.RawMessage, error) {
	// Both inputs are the user id alone, so the bootstrap input converts directly.
	if _, err := eventflow.Change(ctx, identityflow.ActivityActivateUser, identityflow.ActivateInput(in)); err != nil {
		return nil, err
	}
	return eventflow.Change(ctx, identityflow.ActivityChangeRole, identityflow.RoleChangeInput{TargetUserID: in.UserID, Role: "admin", Status: "active"})
}
