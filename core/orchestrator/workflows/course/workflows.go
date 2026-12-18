// Package course holds the course flows the orchestrator runs (sequence doc,
// flows 11, 12 and 14): enroll, withdraw (or an instructor's removal), the
// completion of a course with its certificate (one step each), and the
// recheck of active enrollments after a publish that removed lessons. Their
// names, ids and inputs are in libs/contracts/courseflow.
package course

import (
	"encoding/json"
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
func CompleteCourseWorkflow(ctx workflow.Context, in courseflow.CompleteInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, courseflow.ActivityCompleteCourse, in)
}

// RecheckWorkflow pages through the course's active enrollments, one Recheck
// step per batch of courseflow.RecheckBatch (each step's result is stored, so
// a retried batch changes nothing twice), hands each batch's events off in
// order, and continues as new when Temporal suggests it, carrying only the
// cursor and the pass's count of waiting students.
//
// A student the step skipped because their name has not reached
// user_directory yet is counted as waiting. When a pass ends with any, the
// workflow continues as new with the next pass number, which sleeps
// (courseflow.RecheckRetryDelay: 30 s, doubling, at most 1 h) and pages
// through the course again from the start, until a pass ends with nobody
// waiting. Each pass is a new run, so its steps get new flow_results keys (the
// key holds the run id) and never replay an older pass's answer; the history
// stays bounded.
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
		// Nobody waits on the recheck, so its events are published here, in
		// order, rather than handed to a detached child each.
		for _, ev := range out.All() {
			if err := eventflow.Publish(ctx, ev); err != nil {
				return err
			}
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
