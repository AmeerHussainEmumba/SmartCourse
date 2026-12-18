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
	{"withdraw", coursewf.WithdrawWorkflow, courseflow.PathWithdraw, courseflow.WithdrawInput{EnrollmentID: uuid.New(), Reason: courseflow.ReasonRemoved}},
	{"complete course", coursewf.CompleteCourseWorkflow, courseflow.PathCompleteCourse, courseflow.CompleteInput{EnrollmentID: uuid.New(), LessonKey: uuid.New()}},
	{"delete category", coursewf.DeleteCategoryWorkflow, courseflow.PathDeleteCategory, courseflow.DeleteCategoryInput{ActorID: uuid.New(), CategoryID: uuid.New()}},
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
	reg(courseflow.ActivityCompleteCourse, a.CompleteCourse)
	reg(courseflow.ActivityRecheck, a.Recheck)
	reg(courseflow.ActivityDeleteCategory, a.DeleteCategory)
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

// runLifecycle runs a lifecycle workflow with the real activities against the
// fake course; batch answers come from batches (in order), then More false.
func runLifecycle(t *testing.T, wf any, in any, answers map[string]answer, batches map[string][]answer) (*fakeCourse, *testsuite.TestWorkflowEnvironment, *atomic.Int32) {
	t.Helper()
	f, c := newFakeCourseClient(t, answers)
	f.onCall = func(path string) {
		if q := batches[path]; len(q) > 0 {
			f.answers[path] = q[0]
			batches[path] = q[1:]
		} else if _, ok := batches[path]; ok {
			f.answers[path] = answer{200, `{"Result":{"done":0,"more":false}}`}
		}
	}
	if f.answers == nil {
		f.answers = map[string]answer{}
	}
	a := activities.NewCourse(c)
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	coursewf.Register(env)
	reg := func(name string, fn any) { env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name}) }
	reg(courseflow.ActivityArchiveCourse, a.ArchiveCourse)
	reg(courseflow.ActivityWithdrawBatch, a.WithdrawBatch)
	reg(courseflow.ActivityDeleteEnrollments, a.DeleteEnrollments)
	reg(courseflow.ActivityDeleteCourse, a.DeleteCourse)
	reg(courseflow.ActivityDeleteFiles, a.DeleteFiles)
	reg(courseflow.ActivityEndLifecycle, a.EndLifecycle)
	reg(courseflow.ActivityUnarchiveCourse, a.UnarchiveCourse)
	published := &atomic.Int32{}
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflowOptions(eventflow.PublishEventWorkflowName))
	env.RegisterActivityWithOptions(func(eventflow.EventInput) error { published.Add(1); return nil }, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.ExecuteWorkflow(wf, in)
	return f, env, published
}

func batchAnswer(t *testing.T, more bool, events int) answer {
	o := eventflow.Outcome{}
	b, _ := json.Marshal(courseflow.Batch{Done: events, More: more})
	o.Result = b
	for i := 0; i < events; i++ {
		o.Events = append(o.Events, *eventOf("enrollment.student_withdrawn"))
	}
	raw, _ := json.Marshal(o)
	return answer{200, string(raw)}
}

func TestArchiveWorkflow_ArchivesWithdrawsInBatchesThenEnds(t *testing.T) {
	in := courseflow.LifecycleInput{CourseID: uuid.New()}
	f, env, published := runLifecycle(t, coursewf.ArchiveCourseWorkflow, in,
		map[string]answer{courseflow.PathArchiveCourse: {200, outcomeJSON(t, map[string]bool{"refused": false}, eventOf("course.course_archived"))}},
		map[string][]answer{courseflow.PathWithdrawBatch: {batchAnswer(t, true, 2), batchAnswer(t, false, 1)}})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{courseflow.PathArchiveCourse, courseflow.PathWithdrawBatch, courseflow.PathWithdrawBatch, courseflow.PathEndLifecycle}, f.paths())
	require.EqualValues(t, 4, published.Load(), "course_archived and three withdrawals")
	var b courseflow.BatchInput
	require.NoError(t, json.Unmarshal(f.calls[1].Body, &b))
	require.Equal(t, courseflow.ReasonArchived, b.Reason)
}

func TestArchiveWorkflow_ARefusalEndsTheRun(t *testing.T) {
	f, env, published := runLifecycle(t, coursewf.ArchiveCourseWorkflow, courseflow.LifecycleInput{CourseID: uuid.New()},
		map[string]answer{courseflow.PathArchiveCourse: {200, outcomeJSON(t, map[string]any{"refused": true, "reason": "x"}, nil)}}, nil)
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{courseflow.PathArchiveCourse}, f.paths())
	require.Zero(t, published.Load())
}

func TestDeleteWorkflow_RunsEveryPhase(t *testing.T) {
	f, env, published := runLifecycle(t, coursewf.DeleteCourseWorkflow, courseflow.LifecycleInput{CourseID: uuid.New()},
		map[string]answer{
			courseflow.PathArchiveCourse: {200, outcomeJSON(t, map[string]bool{"refused": false}, eventOf("course.course_archived"))},
			courseflow.PathDeleteCourse:  {200, outcomeJSON(t, struct{}{}, eventOf("course.course_deleted"))},
			courseflow.PathDeleteFiles:   {500, `{"code":"internal","message":"minio down"}`},
		},
		map[string][]answer{
			courseflow.PathWithdrawBatch:     {batchAnswer(t, false, 1)},
			courseflow.PathDeleteEnrollments: {batchAnswer(t, true, 0), batchAnswer(t, false, 0)},
		})
	require.NoError(t, env.GetWorkflowError(), "a files failure does not fail the delete")
	paths := f.paths()
	require.Equal(t, courseflow.PathArchiveCourse, paths[0])
	require.Equal(t, courseflow.PathWithdrawBatch, paths[1])
	require.Equal(t, []string{courseflow.PathDeleteEnrollments, courseflow.PathDeleteEnrollments, courseflow.PathDeleteCourse}, paths[2:5])
	require.Equal(t, courseflow.PathDeleteFiles, paths[len(paths)-1])
	require.NotContains(t, paths, courseflow.PathEndLifecycle)
	require.EqualValues(t, 3, published.Load(), "archived, one withdrawal, deleted")
	var b courseflow.BatchInput
	require.NoError(t, json.Unmarshal(f.calls[1].Body, &b))
	require.Equal(t, courseflow.ReasonDeleted, b.Reason)
}

func TestUnarchiveWorkflow(t *testing.T) {
	f, env, published := runLifecycle(t, coursewf.UnarchiveCourseWorkflow, courseflow.CourseInput{CourseID: uuid.New()},
		map[string]answer{courseflow.PathUnarchiveCourse: {200, outcomeJSON(t, struct{}{}, eventOf("course.course_unarchived"))}}, nil)
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{courseflow.PathUnarchiveCourse}, f.paths())
	require.EqualValues(t, 1, published.Load())
}

// The category delete sends the admin and the category to its step and hands
// course.category_deleted, as the step described it, to the publish workflow.
func TestDeleteCategoryWorkflow_SendsTheActorAndPublishesTheEvent(t *testing.T) {
	in := courseflow.DeleteCategoryInput{ActorID: uuid.New(), CategoryID: uuid.New()}
	ev := eventOf("course.category_deleted")
	ev.AggregateType, ev.AggregateID, ev.ActorID = "category", in.CategoryID, &in.ActorID
	fake, c := newFakeCourseClient(t, map[string]answer{courseflow.PathDeleteCategory: {200, outcomeJSON(t, struct{}{}, ev)}})
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	coursewf.Register(env)
	env.RegisterActivityWithOptions(activities.NewCourse(c).DeleteCategory, activity.RegisterOptions{Name: courseflow.ActivityDeleteCategory})
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflowOptions(eventflow.PublishEventWorkflowName))
	var got []eventflow.EventInput
	env.RegisterActivityWithOptions(func(e eventflow.EventInput) error { got = append(got, e); return nil }, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.ExecuteWorkflow(coursewf.DeleteCategoryWorkflow, in)
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{courseflow.PathDeleteCategory}, fake.paths())
	var sent courseflow.DeleteCategoryInput
	require.NoError(t, json.Unmarshal(fake.calls[0].Body, &sent))
	require.Equal(t, in, sent)
	require.Len(t, got, 1)
	require.Equal(t, ev.EventID, got[0].EventID)
	require.Equal(t, "course.category_deleted", got[0].EventType)
	require.Equal(t, in.ActorID, *got[0].ActorID)
}
