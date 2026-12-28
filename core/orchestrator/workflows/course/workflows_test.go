package course_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// What this file checks, with Temporal's in-process test environment and stub
// activities registered by name (the way course-worker registers the real ones):
// each workflow returns its activity's result, hands every event the activity
// returned to a detached publish, ends a rejection without retry, and retries an
// infrastructure error until the activity answers.

type flowCase struct {
	name     string
	workflow any
	activity string
	input    any
	// async workflows publish inside the workflow; the others hand off.
}

var cases = []flowCase{
	{"enroll", course.EnrollWorkflow, courseflow.ActivityEnroll, courseflow.EnrollInput{EnrollmentID: uuid.New(), StudentID: uuid.New(), CourseID: uuid.New()}},
	{"withdraw", course.WithdrawWorkflow, courseflow.ActivityWithdraw, courseflow.WithdrawInput{EnrollmentID: uuid.New(), Reason: courseflow.ReasonSelf}},
	{"complete course", course.CompleteCourseWorkflow, courseflow.ActivityCompleteCourse, courseflow.CompleteInput{EnrollmentID: uuid.New(), LessonKey: uuid.New()}},
}

// recorder is the publisher behind the real PublishEvent activity.
type recorder struct {
	mu   sync.Mutex
	seen []eventing.DecodedEvent
}

func (r *recorder) Publish(_ context.Context, e eventing.DecodedEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, e)
	return nil
}

func event(typ string) eventflow.EventInput {
	id := uuid.New()
	return eventflow.EventInput{
		EventID: eventflow.EventID(id.String(), "Step", typ, id.String()), EventType: typ, AggregateType: "course", AggregateID: id,
		SchemaVersion: 1, Payload: json.RawMessage(`{}`), OccurredAt: time.Now().UTC(), Seq: 7,
	}
}

func env(t *testing.T, c flowCase, do func(context.Context, any) (eventflow.Outcome, error)) (*testsuite.TestWorkflowEnvironment, *recorder) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	rec := &recorder{}
	course.Register(e)
	eventflow.Register(e, &eventflow.Activities{Pub: rec})
	e.RegisterActivityWithOptions(do, activity.RegisterOptions{Name: c.activity})
	return e, rec
}

func TestWorkflows_ReturnTheResultAndHandOffEveryEvent(t *testing.T) {
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			first, second := event("x.first"), event("x.second")
			e, rec := env(t, c, func(context.Context, any) (eventflow.Outcome, error) {
				o, err := eventflow.NewOutcome(map[string]string{"ok": "yes"}, &first)
				o.Events = []eventflow.EventInput{second}
				return o, err
			})
			e.ExecuteWorkflow(c.workflow, c.input)
			require.NoError(t, e.GetWorkflowError())
			var out json.RawMessage
			require.NoError(t, e.GetWorkflowResult(&out))
			require.JSONEq(t, `{"ok":"yes"}`, string(out))
			require.Len(t, rec.seen, 2, "both events must be published")
			require.Equal(t, []string{"x.first", "x.second"}, []string{rec.seen[0].EventType, rec.seen[1].EventType}, "in the order the step returned them")
		})
	}
}

func TestWorkflows_NoEventPublishesNothing(t *testing.T) {
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e, rec := env(t, c, func(context.Context, any) (eventflow.Outcome, error) { return eventflow.NewOutcome(nil, nil) })
			e.ExecuteWorkflow(c.workflow, c.input)
			require.NoError(t, e.GetWorkflowError())
			require.Empty(t, rec.seen)
		})
	}
}

func TestWorkflows_ARejectionIsNotRetriedAndDecodesToTheSameAppError(t *testing.T) {
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			calls := 0
			e, rec := env(t, c, func(context.Context, any) (eventflow.Outcome, error) {
				calls++
				return eventflow.Outcome{}, eventflow.Fail(apperrors.New(http.StatusConflict, "course_full", "full"))
			})
			e.ExecuteWorkflow(c.workflow, c.input)
			err := eventflow.Decode(e.GetWorkflowError())
			var ae *apperrors.AppError
			require.ErrorAs(t, err, &ae)
			require.Equal(t, http.StatusConflict, ae.HTTPStatus)
			require.Equal(t, "course_full", ae.Code)
			require.Equal(t, 1, calls, "a rejection must not be retried")
			require.Empty(t, rec.seen)
		})
	}
}

func TestWorkflows_AnInfrastructureErrorIsRetriedUntilTheActivityAnswers(t *testing.T) {
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			calls := 0
			ev := event("x.y")
			e, rec := env(t, c, func(context.Context, any) (eventflow.Outcome, error) {
				calls++
				if calls < 3 {
					return eventflow.Outcome{}, eventflow.Fail(apperrors.ErrInternal.Wrap(errors.New("connection reset")))
				}
				return eventflow.NewOutcome(nil, &ev)
			})
			e.ExecuteWorkflow(c.workflow, c.input)
			require.NoError(t, e.GetWorkflowError())
			require.Equal(t, 3, calls)
			require.Len(t, rec.seen, 1)
		})
	}
}

func completeEnv(do func(context.Context, courseflow.CompleteInput) (eventflow.Outcome, error)) (*testsuite.TestWorkflowEnvironment, *recorder) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	rec := &recorder{}
	course.Register(e)
	eventflow.Register(e, &eventflow.Activities{Pub: rec})
	e.RegisterActivityWithOptions(do, activity.RegisterOptions{Name: courseflow.ActivityCompleteCourse})
	return e, rec
}

func namePending() error {
	return eventflow.Fail(apperrors.New(http.StatusConflict, courseflow.CodeNamePending, "not yet"))
}

// A completion whose name is pending is retried a few times with a growing
// wait, and completes once the name has arrived.
func TestCompleteCourse_NamePendingIsRetriedUntilTheNameArrives(t *testing.T) {
	calls := 0
	ev := event("progress.course_completed")
	e, rec := completeEnv(func(context.Context, courseflow.CompleteInput) (eventflow.Outcome, error) {
		calls++
		if calls < 3 {
			return eventflow.Outcome{}, namePending()
		}
		return eventflow.NewOutcome(courseflow.Completed{Completed: true}, &ev)
	})
	var waits []time.Duration
	e.SetOnTimerScheduledListener(func(_ string, d time.Duration) { waits = append(waits, d) })
	e.ExecuteWorkflow(course.CompleteCourseWorkflow, courseflow.CompleteInput{EnrollmentID: uuid.New(), LessonKey: uuid.New()})
	require.NoError(t, e.GetWorkflowError())
	require.Equal(t, 3, calls)
	require.Equal(t, []time.Duration{courseflow.CompleteNameRetryFirst, 2 * courseflow.CompleteNameRetryFirst}, waits)
	require.Len(t, rec.seen, 1)
}

// A name that does not arrive ends the run with the refusal after
// CompleteNameAttempts, so the run closes instead of retrying for ever.
func TestCompleteCourse_NamePendingGivesUpAndCloses(t *testing.T) {
	calls := 0
	e, rec := completeEnv(func(context.Context, courseflow.CompleteInput) (eventflow.Outcome, error) {
		calls++
		return eventflow.Outcome{}, namePending()
	})
	var waited time.Duration
	e.SetOnTimerScheduledListener(func(_ string, d time.Duration) { waited += d })
	e.ExecuteWorkflow(course.CompleteCourseWorkflow, courseflow.CompleteInput{EnrollmentID: uuid.New(), LessonKey: uuid.New()})
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(e.GetWorkflowError()), &ae)
	require.Equal(t, courseflow.CodeNamePending, ae.Code)
	require.Equal(t, courseflow.CompleteNameAttempts, calls)
	require.Equal(t, 15*time.Second, waited, "1+2+4+8 s; the progress read shows completing meanwhile")
	require.Empty(t, rec.seen)
}

func TestWorkflowIDs_NameWhatTheStatusReadFinds(t *testing.T) {
	// An enroll run is named by the enrollment id, itself named by the student,
	// the course and the client's Idempotency-Key: a retry joins the run,
	// another key starts a new one, and GET /enrollments/{id} finds the run.
	s, c := uuid.New(), uuid.New()
	id := courseflow.EnrollmentID(s, c, "k")
	require.Equal(t, courseflow.EnrollWorkflowID(id), courseflow.EnrollWorkflowID(courseflow.EnrollmentID(s, c, "k")))
	require.NotEqual(t, courseflow.EnrollWorkflowID(id), courseflow.EnrollWorkflowID(courseflow.EnrollmentID(s, c, "k2")))
	// A completion is named by the enrollment and its last lesson, so the
	// progress read finds it; course-api restarts a refused one
	// (RetryFailedRuns), so a refusal never answers a later click.
	en, l := uuid.New(), uuid.New()
	require.Equal(t, courseflow.CompleteWorkflowID(en, l), courseflow.CompleteWorkflowID(en, l))
	require.NotEqual(t, courseflow.CompleteWorkflowID(en, l), courseflow.CompleteWorkflowID(en, uuid.New()))
}

// recheckEnv is a test environment for the recheck with do as its step.
func recheckEnv(do func(context.Context, courseflow.RecheckInput) (eventflow.Outcome, error)) (*testsuite.TestWorkflowEnvironment, *recorder) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	rec := &recorder{}
	course.Register(e)
	eventflow.Register(e, &eventflow.Activities{Pub: rec})
	e.RegisterActivityWithOptions(do, activity.RegisterOptions{Name: courseflow.ActivityRecheck})
	return e, rec
}

// continuedWith returns the input the workflow continued as new with.
func continuedWith(t *testing.T, err error) courseflow.RecheckInput {
	t.Helper()
	var can *workflow.ContinueAsNewError
	require.ErrorAs(t, err, &can, "the pass must end in continue-as-new")
	var next courseflow.RecheckInput
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(can.Input, &next))
	return next
}

// A student skipped in pass 1 for a missing name makes the workflow continue as
// new with pass 1 (from the start of the course); that run waits the first
// back-off, pages again, completes them and ends.
func TestRecheck_ASkippedStudentIsCompletedByTheNextPass(t *testing.T) {
	courseID, mid := uuid.New(), uuid.New()

	// Pass 0: two batches; the second has a student waiting for their name.
	var seen []courseflow.RecheckInput
	e, rec := recheckEnv(func(_ context.Context, in courseflow.RecheckInput) (eventflow.Outcome, error) {
		seen = append(seen, in)
		if in.After == nil {
			return eventflow.NewOutcome(courseflow.Rechecked{Next: &mid}, nil)
		}
		return eventflow.NewOutcome(courseflow.Rechecked{Waiting: 1}, nil)
	})
	e.ExecuteWorkflow(course.RecheckWorkflow, courseflow.RecheckInput{CourseID: courseID})
	next := continuedWith(t, e.GetWorkflowError())
	require.Equal(t, courseflow.RecheckInput{CourseID: courseID, Pass: 1}, next, "the next pass starts from the beginning")
	require.Len(t, seen, 2)
	require.Equal(t, courseflow.RecheckInput{CourseID: courseID, After: &mid}, seen[1], "the step gets only the cursor")
	require.Empty(t, rec.seen)

	// Pass 1: the name has arrived.
	completed, issued := event("progress.course_completed"), event("progress.certificate_issued")
	var waited time.Duration
	e, rec = recheckEnv(func(_ context.Context, in courseflow.RecheckInput) (eventflow.Outcome, error) {
		o, err := eventflow.NewOutcome(courseflow.Rechecked{Completed: 1}, &completed)
		o.Events = []eventflow.EventInput{issued}
		return o, err
	})
	e.SetOnTimerScheduledListener(func(_ string, d time.Duration) { waited += d })
	e.ExecuteWorkflow(course.RecheckWorkflow, next)
	require.NoError(t, e.GetWorkflowError(), "nobody waits: the recheck ends")
	require.Equal(t, courseflow.RecheckRetryFirst, waited)
	require.Len(t, rec.seen, 2)
	require.Equal(t, "progress.course_completed", rec.seen[0].EventType)
	require.Equal(t, "progress.certificate_issued", rec.seen[1].EventType)
}

// When Temporal suggests continue-as-new mid-pass, the run continues with the
// cursor, the same pass and the students waiting so far.
func TestRecheck_SuggestedContinueAsNewCarriesTheCursorAndWaiting(t *testing.T) {
	courseID, mid := uuid.New(), uuid.New()
	calls := 0
	e, _ := recheckEnv(func(_ context.Context, in courseflow.RecheckInput) (eventflow.Outcome, error) {
		calls++
		return eventflow.NewOutcome(courseflow.Rechecked{Next: &mid, Waiting: 2}, nil)
	})
	e.SetContinueAsNewSuggested(true)
	e.ExecuteWorkflow(course.RecheckWorkflow, courseflow.RecheckInput{CourseID: courseID, Pass: 2, Waiting: 1})
	require.Equal(t, courseflow.RecheckInput{CourseID: courseID, After: &mid, Pass: 2, Waiting: 3}, continuedWith(t, e.GetWorkflowError()))
	require.Equal(t, 1, calls, "one batch, then continue-as-new")
}

// Waiting students are summed over the batches of a pass (the input stands for
// a run continued mid-pass), and a pass that still has some starts another.
func TestRecheck_StillWaitingRunsAnotherPass(t *testing.T) {
	courseID, mid := uuid.New(), uuid.New()
	e, _ := recheckEnv(func(_ context.Context, in courseflow.RecheckInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(courseflow.Rechecked{Waiting: 2}, nil)
	})
	e.ExecuteWorkflow(course.RecheckWorkflow, courseflow.RecheckInput{CourseID: courseID, After: &mid, Pass: 3, Waiting: 1})
	require.Equal(t, courseflow.RecheckInput{CourseID: courseID, Pass: 4}, continuedWith(t, e.GetWorkflowError()))
}

// Each batch's events go to one detached publish child, in the step's order,
// so the recheck does not wait on Kafka: with every publish failing, the run
// still ends and the child goes on retrying.
func TestRecheck_HandsEachBatchsEventsToOneDetachedPublish(t *testing.T) {
	courseID := uuid.New()
	completed, issued := event("progress.course_completed"), event("progress.certificate_issued")
	e, rec := recheckEnv(func(context.Context, courseflow.RecheckInput) (eventflow.Outcome, error) {
		o, err := eventflow.NewOutcome(courseflow.Rechecked{Completed: 1}, &completed)
		o.Events = []eventflow.EventInput{issued}
		return o, err
	})
	var children []string
	e.SetOnChildWorkflowStartedListener(func(wi *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
		children = append(children, wi.WorkflowType.Name+"/"+wi.WorkflowExecution.ID)
	})
	e.ExecuteWorkflow(course.RecheckWorkflow, courseflow.RecheckInput{CourseID: courseID})
	require.NoError(t, e.GetWorkflowError())
	require.Equal(t, []string{eventflow.PublishEventWorkflowName + "/event-" + completed.EventID.String()}, children,
		"one publish child per batch, named after its first event")
	require.Equal(t, []string{"progress.course_completed", "progress.certificate_issued"},
		[]string{rec.seen[0].EventType, rec.seen[1].EventType}, "in the order the step returned them")
}

func TestRecheck_DoesNotWaitForKafka(t *testing.T) {
	ev := event("progress.course_completed")
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	course.Register(e)
	eventflow.Register(e, &eventflow.Activities{Pub: failing{}})
	e.RegisterActivityWithOptions(func(context.Context, courseflow.RecheckInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(courseflow.Rechecked{Completed: 1}, &ev)
	}, activity.RegisterOptions{Name: courseflow.ActivityRecheck})
	e.SetTestTimeout(10 * time.Second)
	e.ExecuteWorkflow(course.RecheckWorkflow, courseflow.RecheckInput{CourseID: uuid.New()})
	require.True(t, e.IsWorkflowCompleted())
	require.NoError(t, e.GetWorkflowError(), "the run ends while the detached publish retries")
}

// failing is a publisher whose broker is down.
type failing struct{}

func (failing) Publish(context.Context, eventing.DecodedEvent) error {
	return errors.New("kafka: broker not available")
}

// The last allowed pass that still has students waiting fails the run instead
// of starting another; the pass before it still continues.
func TestRecheck_GivesUpAfterTheLastPass(t *testing.T) {
	courseID := uuid.New()
	step := func(context.Context, courseflow.RecheckInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(courseflow.Rechecked{Waiting: 3}, nil)
	}
	e, _ := recheckEnv(step)
	e.ExecuteWorkflow(course.RecheckWorkflow, courseflow.RecheckInput{CourseID: courseID, Pass: courseflow.RecheckMaxPasses - 2})
	require.Equal(t, courseflow.RecheckInput{CourseID: courseID, Pass: courseflow.RecheckMaxPasses - 1}, continuedWith(t, e.GetWorkflowError()))

	e, _ = recheckEnv(step)
	e.ExecuteWorkflow(course.RecheckWorkflow, courseflow.RecheckInput{CourseID: courseID, Pass: courseflow.RecheckMaxPasses - 1})
	err := e.GetWorkflowError()
	var can *workflow.ContinueAsNewError
	require.False(t, errors.As(err, &can), "no pass after the last")
	var ae *temporal.ApplicationError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, course.RecheckGaveUpType, ae.Type())
	require.Contains(t, ae.Error(), courseID.String())
	require.Contains(t, ae.Error(), "3 students waiting")
}

func TestRecheckMaxPasses_SpanAStatsCheck(t *testing.T) {
	var total time.Duration
	for p := 1; p < courseflow.RecheckMaxPasses; p++ {
		total += courseflow.RecheckRetryDelay(p)
	}
	require.Greater(t, total, 24*time.Hour+time.Hour, "the passes must outlast one daily 07:00 directory repair")
}

func TestRecheckRetryDelay_DoublesUpToAnHour(t *testing.T) {
	require.Equal(t, 30*time.Second, courseflow.RecheckRetryDelay(1))
	require.Equal(t, time.Minute, courseflow.RecheckRetryDelay(2))
	require.Equal(t, 4*time.Minute, courseflow.RecheckRetryDelay(4))
	require.Equal(t, 32*time.Minute, courseflow.RecheckRetryDelay(7))
	require.Equal(t, time.Hour, courseflow.RecheckRetryDelay(8))
	require.Equal(t, time.Hour, courseflow.RecheckRetryDelay(1000))
	require.Less(t, courseflow.RecheckRunTimeout, 7*24*time.Hour, "a run must end inside the flow_results prune")
}

// Review fix (PR 6, A2): every batch carries its number within its phase,
// from 0, so a restarted run (which starts from the first phase and batch 0)
// asks the steps for the same batches the stopped run did and gets their
// stored results; every batch's events are handed off.
func TestLifecycle_NumbersEachPhasesBatchesFromZero(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	rec := &recorder{}
	course.Register(e)
	eventflow.Register(e, &eventflow.Activities{Pub: rec})
	var mu sync.Mutex
	calls := map[string][]int{}
	batches := func(name string, more int) func(context.Context, courseflow.BatchInput) (eventflow.Outcome, error) {
		return func(_ context.Context, in courseflow.BatchInput) (eventflow.Outcome, error) {
			mu.Lock()
			defer mu.Unlock()
			calls[name] = append(calls[name], in.Batch)
			var ev *eventflow.EventInput
			if name == courseflow.ActivityWithdrawBatch {
				w := event("enrollment.student_withdrawn")
				ev = &w
			}
			return eventflow.NewOutcome(courseflow.Batch{Done: 1, More: len(calls[name]) <= more}, ev)
		}
	}
	archived := event("course.course_archived")
	e.RegisterActivityWithOptions(func(context.Context, courseflow.LifecycleInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(map[string]bool{"refused": false}, &archived)
	}, activity.RegisterOptions{Name: courseflow.ActivityArchiveCourse})
	e.RegisterActivityWithOptions(batches(courseflow.ActivityWithdrawBatch, 2), activity.RegisterOptions{Name: courseflow.ActivityWithdrawBatch})
	e.RegisterActivityWithOptions(batches(courseflow.ActivityDeleteEnrollments, 1), activity.RegisterOptions{Name: courseflow.ActivityDeleteEnrollments})
	deleted := event("course.course_deleted")
	e.RegisterActivityWithOptions(func(context.Context, courseflow.CourseInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(nil, &deleted)
	}, activity.RegisterOptions{Name: courseflow.ActivityDeleteCourse})
	e.RegisterActivityWithOptions(func(context.Context, courseflow.CourseInput) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, nil
	}, activity.RegisterOptions{Name: courseflow.ActivityDeleteFiles})

	e.ExecuteWorkflow(course.DeleteCourseWorkflow, courseflow.LifecycleInput{CourseID: uuid.New()})
	require.NoError(t, e.GetWorkflowError())
	require.Equal(t, []int{0, 1, 2}, calls[courseflow.ActivityWithdrawBatch])
	require.Equal(t, []int{0, 1}, calls[courseflow.ActivityDeleteEnrollments])
	types := []string{}
	for _, ev := range rec.seen {
		types = append(types, ev.EventType)
	}
	require.ElementsMatch(t, []string{"course.course_archived", "enrollment.student_withdrawn", "enrollment.student_withdrawn", "enrollment.student_withdrawn", "course.course_deleted"}, types)
}

// Any other refusal (here 409 enrollment_not_active) is not a name wait: the
// run ends at once with it, with no retry and no timer. And a failure that is
// not a step refusal at all is not treated as one either.
func TestCompleteCourse_OtherRefusalsEndAtOnce(t *testing.T) {
	for name, fail := range map[string]error{
		"another refusal": eventflow.Fail(apperrors.New(http.StatusConflict, "enrollment_not_active", "no")),
		"not a refusal":   temporal.NewNonRetryableApplicationError("boom", "SomethingElse", nil),
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			e, rec := completeEnv(func(context.Context, courseflow.CompleteInput) (eventflow.Outcome, error) {
				calls++
				return eventflow.Outcome{}, fail
			})
			timers := 0
			e.SetOnTimerScheduledListener(func(string, time.Duration) { timers++ })
			e.ExecuteWorkflow(course.CompleteCourseWorkflow, courseflow.CompleteInput{EnrollmentID: uuid.New(), LessonKey: uuid.New()})
			require.Error(t, e.GetWorkflowError())
			require.Equal(t, 1, calls)
			require.Zero(t, timers)
			require.Empty(t, rec.seen)
		})
	}
}
