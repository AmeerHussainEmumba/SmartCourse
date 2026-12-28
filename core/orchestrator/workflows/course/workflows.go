// Package course holds the course flows the orchestrator runs (sequence doc,
// flows 11, 12 and 14): enroll, withdraw (or an instructor's removal), the
// completion of a course with its certificate (one step each), and the
// recheck of active enrollments after a publish that removed lessons. Their
// names, ids and inputs are in libs/contracts/courseflow.
package course

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	courseflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Registry is what Register needs of a worker.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers the course workflows by their contract names.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(EnrollWorkflow, workflow.RegisterOptions{Name: courseflow.EnrollWorkflowName})
	r.RegisterWorkflowWithOptions(WithdrawWorkflow, workflow.RegisterOptions{Name: courseflow.WithdrawWorkflowName})
	r.RegisterWorkflowWithOptions(CompleteCourseWorkflow, workflow.RegisterOptions{Name: courseflow.CompleteCourseWorkflowName})
	r.RegisterWorkflowWithOptions(ArchiveCourseWorkflow, workflow.RegisterOptions{Name: courseflow.ArchiveWorkflowName})
	r.RegisterWorkflowWithOptions(DeleteCourseWorkflow, workflow.RegisterOptions{Name: courseflow.DeleteWorkflowName})
	r.RegisterWorkflowWithOptions(UnarchiveCourseWorkflow, workflow.RegisterOptions{Name: courseflow.UnarchiveWorkflowName})
	r.RegisterWorkflowWithOptions(DeleteCategoryWorkflow, workflow.RegisterOptions{Name: courseflow.DeleteCategoryWorkflowName})
	RegisterRecheck(r)
}

// RegisterRecheck registers the recheck alone: the publish workflow starts it
// as a child on its own queue, so the publish-flow worker registers it too.
func RegisterRecheck(r Registry) {
	r.RegisterWorkflowWithOptions(RecheckWorkflow, workflow.RegisterOptions{Name: courseflow.RecheckWorkflowName})
}

// EnrollWorkflow is the enroll step and the hand-off of student_enrolled.
func EnrollWorkflow(ctx workflow.Context, in courseflow.EnrollInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, courseflow.ActivityEnroll, in)
}

// WithdrawWorkflow is the withdraw step and the hand-off of student_withdrawn.
func WithdrawWorkflow(ctx workflow.Context, in courseflow.WithdrawInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, courseflow.ActivityWithdraw, in)
}

// CompleteCourseWorkflow is the completion step and the hand-off of
// course_completed and certificate_issued, in that order.
//
// The step refuses with courseflow.CodeNamePending, writing nothing, while the
// student's name has not reached course's user_directory. That refusal is
// retried courseflow.CompleteNameAttempts times in all, waiting
// courseflow.CompleteNameRetryFirst and doubling, and then ends the run with
// it: the run always closes, and the student's next click runs it again under
// the same id (course-api starts it with eventflow.RetryFailedRuns, which
// restarts a refused run), not a replay of this answer.
func CompleteCourseWorkflow(ctx workflow.Context, in courseflow.CompleteInput) (json.RawMessage, error) {
	wait := courseflow.CompleteNameRetryFirst
	for attempt := 1; ; attempt++ {
		out, err := eventflow.RunStep(ctx, courseflow.ActivityCompleteCourse, in)
		if err == nil {
			if err := eventflow.HandOffOutcomes(ctx, out); err != nil {
				return nil, err
			}
			return out.Result, nil
		}
		if attempt >= courseflow.CompleteNameAttempts || !namePending(err) {
			return nil, err
		}
		if err := workflow.Sleep(ctx, wait); err != nil {
			return nil, err
		}
		wait *= 2
	}
}

// namePending reports whether err is the completion step's name_pending
// refusal.
func namePending(err error) bool {
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.Type() != eventflow.AppErrorType {
		return false
	}
	var status int
	var code string
	return appErr.Details(&status, &code) == nil && code == courseflow.CodeNamePending
}

// RecheckGaveUpType is the error type of a recheck that stopped after
// courseflow.RecheckMaxPasses with students still waiting.
const RecheckGaveUpType = "RecheckGaveUp"

// RecheckWorkflow pages through the course's active enrollments, one Recheck
// step per batch of courseflow.RecheckBatch (each step's result is stored, so
// a retried batch changes nothing twice), hands each batch's events off in
// order, and continues as new when Temporal suggests it, carrying only the
// cursor and the pass's count of waiting students.
//
// Each batch's events (course_completed then certificate_issued, per student)
// go to ONE detached publish child (eventflow.HandOffAll), in the order the
// step returned them, rather than being published inline: a completion is
// committed once its step answers, so its events must survive a Kafka outage
// longer than courseflow.RecheckRunTimeout, which would otherwise time the run
// out with them unsent. The child retries without limit and outlives the run.
//
// A student the step skipped because their name has not reached
// user_directory yet is counted as waiting. When a pass ends with any, the
// workflow continues as new with the next pass number, which sleeps
// (courseflow.RecheckRetryDelay: 30 s, doubling, at most 1 h) and pages
// through the course again from the start, until a pass ends with nobody
// waiting. Each pass is a new run, so its steps get new flow_results keys (the
// key holds the run id) and never replay an older pass's answer; the history
// stays bounded.
//
// The passes stop after courseflow.RecheckMaxPasses (about 41 hours): a name
// that never arrives must not keep the scan going for ever. That span always
// holds one 07:00 stats check, whose user_directory repair restores a missing
// name, so a student still waiting after it points at a fault; the last pass
// logs an error naming the course and the count and fails the run, so it shows
// as a failed workflow.
func RecheckWorkflow(ctx workflow.Context, in courseflow.RecheckInput) error {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute,
			NonRetryableErrorTypes: []string{eventflow.AppErrorType},
		},
	})
	if in.Pass > 0 && in.After == nil {
		if err := workflow.Sleep(ctx, courseflow.RecheckRetryDelay(in.Pass)); err != nil {
			return err
		}
	}
	for {
		var out eventflow.Outcome
		batch := courseflow.RecheckInput{CourseID: in.CourseID, After: in.After}
		if err := workflow.ExecuteActivity(actx, courseflow.ActivityRecheck, batch).Get(ctx, &out); err != nil {
			return err
		}
		if err := eventflow.HandOffAll(ctx, out.All()); err != nil {
			return err
		}
		var res courseflow.Rechecked
		if len(out.Result) > 0 {
			if err := json.Unmarshal(out.Result, &res); err != nil {
				return err
			}
		}
		in.Waiting += res.Waiting
		if res.Next == nil {
			if in.Waiting == 0 {
				return nil
			}
			if in.Pass+1 >= courseflow.RecheckMaxPasses {
				workflow.GetLogger(ctx).Error("recheck gave up: students still wait for their name after the last pass",
					"course_id", in.CourseID, "waiting", in.Waiting, "passes", in.Pass+1)
				return temporal.NewNonRetryableApplicationError(
					fmt.Sprintf("recheck of course %s gave up after %d passes with %d students waiting for their name",
						in.CourseID, in.Pass+1, in.Waiting), RecheckGaveUpType, nil)
			}
			workflow.GetLogger(ctx).Info("recheck pass left students waiting for their name; another pass follows",
				"pass", in.Pass, "waiting", in.Waiting)
			return workflow.NewContinueAsNewError(ctx, RecheckWorkflow,
				courseflow.RecheckInput{CourseID: in.CourseID, Pass: in.Pass + 1})
		}
		in.After = res.Next
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, RecheckWorkflow, in)
		}
	}
}
