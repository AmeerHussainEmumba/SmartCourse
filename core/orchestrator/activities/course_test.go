package activities_test

import (
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/activities"
	coursewf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// What this file checks: the course flows' activities are thin HTTP clients of the
// course internal API (ADR-0039), run inside the real workflows in Temporal's test
// environment. Each workflow calls its step once with the identity of the activity
// that made the call, a refusal (4xx) is a non-retryable rejection with the
// original status and code, a 5xx is retried until the step answers, and the event
// the step describes is handed to the publish workflow.

type flow struct {
	name     string
	workflow any
	path     string
	input    any
}

var flows = []flow{
	{"enroll", coursewf.EnrollWorkflow, courseflow.PathEnroll, courseflow.EnrollInput{EnrollmentID: uuid.New(), StudentID: uuid.New(), CourseID: uuid.New()}},
	{"withdraw", coursewf.WithdrawWorkflow, courseflow.PathWithdraw, courseflow.WithdrawInput{StudentID: uuid.New(), EnrollmentID: uuid.New()}},
	{"complete lesson", coursewf.CompleteLessonWorkflow, courseflow.PathCompleteLesson, courseflow.CompleteLessonInput{StudentID: uuid.New(), EnrollmentID: uuid.New(), LessonKey: uuid.New()}},
	{"archive", coursewf.ArchiveCourseWorkflow, courseflow.PathArchiveCourse, courseflow.ArchiveInput{CourseID: uuid.New(), InstructorID: uuid.New()}},
	{"issue certificate", coursewf.IssueCertificateWorkflow, courseflow.PathIssueCertificate, courseflow.IssueCertificateInput{EnrollmentID: uuid.New(), StudentID: uuid.New()}},
}

func outcomeJSON(t *testing.T, result any, ev *eventflow.EventInput) string {
	t.Helper()
	o, err := eventflow.NewOutcome(result, ev)
	require.NoError(t, err)
	b, err := json.Marshal(o)
	require.NoError(t, err)
	return string(b)
}

func eventOf(typ string) *eventflow.EventInput {
	id := uuid.New()
	return &eventflow.EventInput{
		EventID: eventflow.EventID(id.String(), "Step", typ, id.String()), EventType: typ, AggregateType: "course", AggregateID: id,
		SchemaVersion: 1, Payload: json.RawMessage(`{}`), Seq: 5,
	}
}

// run executes the workflow with the five course activities and a counting stub for
// the Kafka publish activity.
func run(t *testing.T, a *activities.Course, f flow) (*testsuite.TestWorkflowEnvironment, *atomic.Int32) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	coursewf.Register(env)
	reg := func(name string, fn any) { env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name}) }
	reg(courseflow.ActivityEnroll, a.Enroll)
	reg(courseflow.ActivityWithdraw, a.Withdraw)
	reg(courseflow.ActivityCompleteLesson, a.CompleteLesson)
	reg(courseflow.ActivityArchiveCourse, a.ArchiveCourse)
	reg(courseflow.ActivityIssueCertificate, a.IssueCertificate)
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflowOptions(eventflow.PublishEventWorkflowName))
	published := &atomic.Int32{}
	env.RegisterActivityWithOptions(func(eventflow.EventInput) error { published.Add(1); return nil }, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.ExecuteWorkflow(f.workflow, f.input)
	return env, published
}

func TestCourseFlows_EachFlowCallsItsStepOnceUnderTheActivityIdentity_AndPublishesTheEvent(t *testing.T) {
	for _, f := range flows {
		t.Run(f.name, func(t *testing.T) {
			fake, c := newFakeCourseClient(t, nil)
			fake.answers = map[string]answer{f.path: {200, outcomeJSON(t, map[string]string{"ok": "yes"}, eventOf("x.happened"))}}
			env, published := run(t, activities.NewCourse(c), f)

			require.True(t, env.IsWorkflowCompleted())
			require.NoError(t, env.GetWorkflowError())
			require.Equal(t, []string{f.path}, fake.paths(), "the step is called exactly once")
			require.NotEmpty(t, fake.calls[0].Identity.WorkflowID, "the call carries the workflow id")
			require.NotEmpty(t, fake.calls[0].Identity.ActivityID, "the call carries the activity id")
			require.EqualValues(t, 1, published.Load(), "the event the step described is handed to the publish workflow")
		})
	}
}

func TestCourseFlows_ARefusalIsNotRetriedAndKeepsItsStatusAndCode(t *testing.T) {
	for _, f := range flows {
		t.Run(f.name, func(t *testing.T) {
			fake, c := newFakeCourseClient(t, map[string]answer{f.path: {409, `{"code":"course_full","message":"This course is full."}`}})
			env, published := run(t, activities.NewCourse(c), f)

			require.True(t, env.IsWorkflowCompleted())
			err := env.GetWorkflowError()
			require.Error(t, err)
			ae, ok := apperrors.As(eventflow.Decode(err))
			require.True(t, ok, "the workflow error decodes to an AppError: %v", err)
			require.Equal(t, "course_full", ae.Code)
			require.Equal(t, 409, ae.HTTPStatus)
			require.Equal(t, []string{f.path}, fake.paths(), "a refusal is not retried")
			require.EqualValues(t, 0, published.Load(), "a refused step publishes nothing")
		})
	}
}

func TestCourseFlows_AServerErrorIsRetriedUntilTheStepAnswers(t *testing.T) {
	for _, f := range flows {
		t.Run(f.name, func(t *testing.T) {
			fake, c := newFakeCourseClient(t, nil)
			fake.answers = map[string]answer{f.path: {200, outcomeJSON(t, nil, eventOf("x.happened"))}}
			fake.fail5xx = map[string]int{f.path: 2}
			env, published := run(t, activities.NewCourse(c), f)

			require.True(t, env.IsWorkflowCompleted())
			require.NoError(t, env.GetWorkflowError(), "two 500s then an answer ends well")
			require.Len(t, fake.paths(), 3, "the step is called until it answers")
			require.EqualValues(t, 1, published.Load())
		})
	}
}

func TestCourseFlows_NoEventPublishesNothing(t *testing.T) {
	f := flows[1] // withdraw: an enrollment already withdrawn changes nothing and has no event
	_, c := newFakeCourseClient(t, map[string]answer{f.path: {200, outcomeJSON(t, nil, nil)}})
	env, published := run(t, activities.NewCourse(c), f)
	require.NoError(t, env.GetWorkflowError())
	require.EqualValues(t, 0, published.Load())
}
