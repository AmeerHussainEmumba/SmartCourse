package course

import (
	"encoding/json"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	courseflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Lifecycle phases, carried across a continue-as-new.
const (
	phaseArchive = iota
	phaseWithdraw
	phaseDeleteEnrollments
	phaseDeleteCourse
)

func lifecycleOpts(attempts int32) workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute, MaximumAttempts: attempts,
			NonRetryableErrorTypes: []string{eventflow.AppErrorType},
		},
	}
}

// ArchiveCourseWorkflow archives a course (sequence doc, flow 15).
func ArchiveCourseWorkflow(ctx workflow.Context, in courseflow.LifecycleInput) error {
	in.Delete = false
	return lifecycle(ctx, in, ArchiveCourseWorkflow)
}

// DeleteCourseWorkflow deletes a course (flow 17): archive, withdraw everyone,
// delete the enrollments, the course and its files.
func DeleteCourseWorkflow(ctx workflow.Context, in courseflow.LifecycleInput) error {
	in.Delete = true
	return lifecycle(ctx, in, DeleteCourseWorkflow)
}

// lifecycle runs the archive or delete from in.Phase. The first step is the
// deciding one; once it has committed, every later step runs on a
// disconnected context and is retried without limit (a cancel cannot leave a
// half-archived course), and each batch's events are published in order here
// (nobody waits on the run). Batches loop until a step reports no more work,
// continuing as new when Temporal suggests it. Each batch carries its number
// within the phase (in.Batch): the steps store their results per workflow id
// and number, so a run restarted from the start (course-worker's restart job,
// a second click) replays what a stopped run committed, events included, and
// hands those events off again before it goes on.
func lifecycle(ctx workflow.Context, in courseflow.LifecycleInput, self any) error {
	reason := courseflow.ReasonArchived
	if in.Delete {
		reason = courseflow.ReasonDeleted
	}
	course := courseflow.CourseInput{CourseID: in.CourseID}
	batch := courseflow.BatchInput{CourseID: in.CourseID, Reason: reason}

	dctx, _ := workflow.NewDisconnectedContext(ctx)
	if in.Phase == phaseArchive {
		out, err := run(ctx, courseflow.ActivityArchiveCourse, lifecycleOpts(10), in)
		if err != nil {
			return err // a rejection: the run lost the course; nothing changed
		}
		var res struct {
			Refused bool `json:"refused"`
		}
		if len(out.Result) > 0 {
			if err := json.Unmarshal(out.Result, &res); err != nil {
				return err
			}
		}
		if res.Refused {
			return nil // the step cleared the claim
		}
		// From here the course is archived: everything runs on the
		// disconnected context, events included.
		if err := publishAll(dctx, out); err != nil {
			return err
		}
		in.Phase = phaseWithdraw
	}
	for in.Phase == phaseWithdraw || in.Phase == phaseDeleteEnrollments {
		activity := courseflow.ActivityWithdrawBatch
		if in.Phase == phaseDeleteEnrollments {
			activity = courseflow.ActivityDeleteEnrollments
		}
		batch.Batch = in.Batch
		out, err := run(dctx, activity, lifecycleOpts(0), batch)
		if err != nil {
			return err
		}
		in.Batch++
		if err := publishAll(dctx, out); err != nil {
			return err
		}
		var b courseflow.Batch
		if len(out.Result) > 0 {
			if err := json.Unmarshal(out.Result, &b); err != nil {
				return err
			}
		}
		if !b.More {
			switch {
			case in.Phase == phaseWithdraw && !in.Delete:
				_, err := run(dctx, courseflow.ActivityEndLifecycle, lifecycleOpts(0), course)
				return err
			case in.Phase == phaseWithdraw:
				in.Phase = phaseDeleteEnrollments
			default:
				in.Phase = phaseDeleteCourse
			}
			in.Batch = 0
			continue
		}
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, self, in)
		}
	}
	out, err := run(dctx, courseflow.ActivityDeleteCourse, lifecycleOpts(0), course)
	if err != nil {
		return err
	}
	if err := publishAll(dctx, out); err != nil {
		return err
	}
	// The files go last, retried on their own; the hourly cleanup removes
	// whatever is left if this gives up.
	if _, err := run(dctx, courseflow.ActivityDeleteFiles, lifecycleOpts(10), course); err != nil {
		workflow.GetLogger(ctx).Error("course files not deleted; the cleanup job will", "error", err)
	}
	return nil
}

// UnarchiveCourseWorkflow is the unarchive step and the hand-off of
// course_unarchived (flow 16); course-api starts it without waiting (202).
func UnarchiveCourseWorkflow(ctx workflow.Context, in courseflow.CourseInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, courseflow.ActivityUnarchiveCourse, in)
}

func run(ctx workflow.Context, name string, opts workflow.ActivityOptions, in any) (eventflow.Outcome, error) {
	var out eventflow.Outcome
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), name, in).Get(ctx, &out)
	return out, err
}

// publishAll hands a batch's events, in order, to one detached publish (the
// design's "detached publish, in order"): the run never waits on Kafka.
func publishAll(ctx workflow.Context, out eventflow.Outcome) error {
	return eventflow.HandOffAll(ctx, out.All())
}
