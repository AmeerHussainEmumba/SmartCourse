package course_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// What this file checks: the archive and delete lifecycle stops at the first
// step that refuses for good (a non-retryable rejection) or answers with a
// result it cannot read, runs nothing after it, and treats a failed file
// delete as the cleanup job's business (the run still succeeds). The happy
// paths over HTTP are in activities/course_test.go.

type lifecycleWorld struct {
	mu    sync.Mutex
	calls []string
	// fail makes a step refuse for good; bad makes it answer a result that
	// is not the step's shape.
	fail, bad map[string]bool
	refused   bool
}

func (w *lifecycleWorld) step(name string, result any) func(context.Context, json.RawMessage) (eventflow.Outcome, error) {
	return func(context.Context, json.RawMessage) (eventflow.Outcome, error) {
		w.mu.Lock()
		w.calls = append(w.calls, name)
		w.mu.Unlock()
		if w.fail[name] {
			return eventflow.Outcome{}, temporal.NewNonRetryableApplicationError("refused by "+name, eventflow.AppErrorType, nil)
		}
		if w.bad[name] {
			return eventflow.Outcome{Result: json.RawMessage(`"not an object"`)}, nil
		}
		b, _ := json.Marshal(result)
		return eventflow.Outcome{Result: b}, nil
	}
}

func runLifecycle(t *testing.T, w *lifecycleWorld, wf any) error {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	course.Register(e)
	eventflow.Register(e, &eventflow.Activities{Pub: &recorder{}})
	reg := func(name string, result any) {
		e.RegisterActivityWithOptions(w.step(name, result), activity.RegisterOptions{Name: name})
	}
	reg(courseflow.ActivityArchiveCourse, map[string]bool{"refused": w.refused})
	reg(courseflow.ActivityWithdrawBatch, courseflow.Batch{})
	reg(courseflow.ActivityDeleteEnrollments, courseflow.Batch{})
	reg(courseflow.ActivityDeleteCourse, map[string]any{})
	reg(courseflow.ActivityDeleteFiles, map[string]any{})
	reg(courseflow.ActivityEndLifecycle, map[string]any{})
	e.ExecuteWorkflow(wf, courseflow.LifecycleInput{CourseID: uuid.New()})
	require.True(t, e.IsWorkflowCompleted())
	return e.GetWorkflowError()
}

func TestLifecycle_TheDeleteRunsEveryPhaseInOrder(t *testing.T) {
	w := &lifecycleWorld{}
	require.NoError(t, runLifecycle(t, w, course.DeleteCourseWorkflow))
	require.Equal(t, []string{
		courseflow.ActivityArchiveCourse, courseflow.ActivityWithdrawBatch, courseflow.ActivityDeleteEnrollments,
		courseflow.ActivityDeleteCourse, courseflow.ActivityDeleteFiles,
	}, w.calls)
}

func TestLifecycle_ARefusedArchiveEndsTheRunWithNothingElse(t *testing.T) {
	w := &lifecycleWorld{refused: true}
	require.NoError(t, runLifecycle(t, w, course.ArchiveCourseWorkflow))
	require.Equal(t, []string{courseflow.ActivityArchiveCourse}, w.calls)
}

// A failed file delete is left to the hourly cleanup: the course is deleted
// and the run succeeds.
func TestLifecycle_AFailedFileDeleteDoesNotFailTheDelete(t *testing.T) {
	w := &lifecycleWorld{fail: map[string]bool{courseflow.ActivityDeleteFiles: true}}
	require.NoError(t, runLifecycle(t, w, course.DeleteCourseWorkflow))
	require.Contains(t, w.calls, courseflow.ActivityDeleteCourse)
}

func TestLifecycle_AStepThatRefusesOrAnswersGarbageStopsTheRun(t *testing.T) {
	cases := []struct {
		name     string
		wf       any
		step     string
		garbage  bool
		wantLast string
	}{
		{"archive refused", course.ArchiveCourseWorkflow, courseflow.ActivityArchiveCourse, false, courseflow.ActivityArchiveCourse},
		{"archive garbage", course.ArchiveCourseWorkflow, courseflow.ActivityArchiveCourse, true, courseflow.ActivityArchiveCourse},
		{"withdraw refused", course.ArchiveCourseWorkflow, courseflow.ActivityWithdrawBatch, false, courseflow.ActivityWithdrawBatch},
		{"withdraw garbage", course.ArchiveCourseWorkflow, courseflow.ActivityWithdrawBatch, true, courseflow.ActivityWithdrawBatch},
		{"end refused", course.ArchiveCourseWorkflow, courseflow.ActivityEndLifecycle, false, courseflow.ActivityEndLifecycle},
		{"delete enrollments refused", course.DeleteCourseWorkflow, courseflow.ActivityDeleteEnrollments, false, courseflow.ActivityDeleteEnrollments},
		{"delete course refused", course.DeleteCourseWorkflow, courseflow.ActivityDeleteCourse, false, courseflow.ActivityDeleteCourse},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := &lifecycleWorld{fail: map[string]bool{}, bad: map[string]bool{}}
			if c.garbage {
				w.bad[c.step] = true
			} else {
				w.fail[c.step] = true
			}
			err := runLifecycle(t, w, c.wf)
			require.Error(t, err)
			if !c.garbage {
				require.ErrorContains(t, err, "refused by "+c.step)
			}
			require.Equal(t, c.wantLast, w.calls[len(w.calls)-1], "nothing runs after the failed step: %v", w.calls)
			require.NotContains(t, w.calls, courseflow.ActivityDeleteFiles)
		})
	}
}

// A recheck batch that is refused for good, or answers a result that is not
// a Rechecked, fails the run instead of looping on it.
func TestRecheck_ARefusedOrUnreadableBatchFailsTheRun(t *testing.T) {
	for _, garbage := range []bool{false, true} {
		w := &lifecycleWorld{fail: map[string]bool{courseflow.ActivityRecheck: !garbage}, bad: map[string]bool{courseflow.ActivityRecheck: garbage}}
		var suite testsuite.WorkflowTestSuite
		e := suite.NewTestWorkflowEnvironment()
		course.Register(e)
		eventflow.Register(e, &eventflow.Activities{Pub: &recorder{}})
		e.RegisterActivityWithOptions(w.step(courseflow.ActivityRecheck, nil), activity.RegisterOptions{Name: courseflow.ActivityRecheck})
		e.ExecuteWorkflow(course.RecheckWorkflow, courseflow.RecheckInput{CourseID: uuid.New()})
		require.True(t, e.IsWorkflowCompleted())
		require.Error(t, e.GetWorkflowError(), "garbage=%v", garbage)
		require.Len(t, w.calls, 1, "a failed batch is not retried in a loop")
	}
}
