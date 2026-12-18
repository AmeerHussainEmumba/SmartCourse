package identity

import (
	"encoding/json"
	"errors"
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

// ActivateUserWorkflow completes a registration: when the emailed link is
// clicked, the API saves the password hash and name on the pending user in its
// own transaction and starts this workflow with the user id alone (the password
// never passes through Temporal). ActivateUser moves the user to active and
// returns identity.user_activated, which is handed to a detached publish. If
// the start fails, the pending-user sweeper starts it again.
func ActivateUserWorkflow(ctx workflow.Context, in identityflow.ActivateInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, identityflow.ActivityActivateUser, in)
}

// ChangeRoleWorkflow runs the ChangeRole step, the deciding step: identity
// re-reads the acting admin's authorization entry (in.ActorID), then locks the
// admins and the user, deletes the user's authorization entry (confirmed by
// the standby), commits the new role and status and describes
// identity.user_role_changed. No entry is written: the next request rebuilds it
// under the lock (sequence doc, flow 3). When the change suspends or deletes
// the user, the course side (withdraw the student's active enrollments, archive
// the instructor's live courses) runs afterwards in the detached
// CourseStepsWorkflow; reactivating the user cancels a course side still
// running.
func ChangeRoleWorkflow(ctx workflow.Context, in identityflow.RoleChangeInput) (json.RawMessage, error) {
	raw, err := eventflow.Change(ctx, identityflow.ActivityChangeRole, in)
	if err != nil {
		return nil, err
	}
	var res identityflow.RoleChanged
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, err
	}
	if !res.Changed {
		return raw, nil
	}
	stepsID := CourseStepsWorkflowID(in.TargetUserID)
	if res.Status == "active" && res.PreviousStatus != "" && res.PreviousStatus != "active" {
		// Reactivated: stop the course side of an earlier suspension, so it
		// withdraws no new enrollment and archives no course of an active user.
		if err := workflow.RequestCancelExternalWorkflow(ctx, stepsID, "").Get(ctx, nil); err != nil {
			workflow.GetLogger(ctx).Debug("no course steps to cancel", "error", err)
		}
		return raw, nil
	}
	if res.Status != "suspended" && res.Status != "deleted" {
		return raw, nil
	}
	// The course side runs in a detached child (one per user), so the admin's
	// request is answered once the role is committed, not after every batch.
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        stepsID,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
	})
	steps := CourseStepsInput{UserID: in.TargetUserID, Status: res.Status, RoleChangeWorkflow: workflow.GetInfo(ctx).WorkflowExecution.ID}
	if err := workflow.ExecuteChildWorkflow(cctx, CourseStepsWorkflowName, steps).GetChildWorkflowExecution().Get(ctx, nil); err != nil {
		var already *temporal.ChildWorkflowExecutionAlreadyStartedError
		if !errors.As(err, &already) {
			return nil, err
		}
		// A suspension's course side is still running (suspend, then delete):
		// it covers this change too.
	}
	return raw, nil
}

// CourseStepsWorkflowID names the course side of a user's suspension or
// deletion: one per user, so a reactivation can cancel it.
func CourseStepsWorkflowID(userID uuid.UUID) string { return "role-change-courses-" + userID.String() }

// CourseStepsWorkflowName is the course side of a role change that suspends or
// deletes a user.
const CourseStepsWorkflowName = "RoleChangeCourseStepsWorkflow"

// CourseTaskQueue is the queue the system archives start on (the course
// workers'); the worker sets it at start-up from its configuration.
var CourseTaskQueue = "course-flows"

// CourseStepsInput is the course side's input. Pass counts the passes done
// (a second pass catches an enroll or a first publish that raced the first).
type CourseStepsInput struct {
	UserID             uuid.UUID
	Status             string
	RoleChangeWorkflow string
	Pass               int
}

// secondPassAfter is the wait before the second pass: longer than any step
// that read the user's entry before the suspension could still be running.
const secondPassAfter = 2 * time.Minute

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
	for ; in.Pass < 2; in.Pass++ {
		if in.Pass == 1 {
			if err := workflow.Sleep(ctx, secondPassAfter); err != nil {
				return err
			}
		}
		if err := coursePass(ctx, actx, &in); err != nil {
			return err
		}
	}
	return nil
}

// coursePass withdraws the user's enrollments, then claims and archives any
// live course they own (whatever their role: an owner demoted earlier still
// owns courses). A step that finds the user active again stops the pass.
func coursePass(ctx, actx workflow.Context, in *CourseStepsInput) error {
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
		if b.Stopped {
			return nil
		}
		if !b.More {
			break
		}
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, CourseStepsWorkflow, *in)
		}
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
		if claimed.Stopped {
			return nil
		}
		startArchives(ctx, claimed.Courses)
		if claimed.Waiting == 0 {
			return nil
		}
		if err := workflow.Sleep(ctx, time.Minute); err != nil {
			return err
		}
	}
	return temporal.NewApplicationError("live courses of a suspended or deleted user are still held by another run after an hour", "CourseStepsIncomplete")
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
// and with the password it was given. Both events go to one detached publish,
// in that order: a consumer never sees the role change of a user it has not
// yet seen activated.
func BootstrapAdminWorkflow(ctx workflow.Context, in identityflow.BootstrapInput) (json.RawMessage, error) {
	// Both inputs are the user id alone, so the bootstrap input converts directly.
	activated, err := eventflow.RunStep(ctx, identityflow.ActivityActivateUser, identityflow.ActivateInput(in))
	if err != nil {
		return nil, err
	}
	promoted, err := eventflow.RunStep(ctx, identityflow.ActivityChangeRole, identityflow.RoleChangeInput{TargetUserID: in.UserID, Role: "admin", Status: "active"})
	if err != nil {
		return nil, err
	}
	if err := eventflow.HandOffOutcomes(ctx, activated, promoted); err != nil {
		return nil, err
	}
	return promoted.Result, nil
}
