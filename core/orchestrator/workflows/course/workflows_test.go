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
	"go.temporal.io/sdk/testsuite"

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
	{"enroll", course.EnrollWorkflow, courseflow.ActivityEnroll, courseflow.EnrollInput{StudentID: uuid.New(), CourseID: uuid.New()}},
	{"withdraw", course.WithdrawWorkflow, courseflow.ActivityWithdraw, courseflow.WithdrawInput{StudentID: uuid.New(), EnrollmentID: uuid.New()}},
	{"complete lesson", course.CompleteLessonWorkflow, courseflow.ActivityCompleteLesson, courseflow.CompleteLessonInput{StudentID: uuid.New(), EnrollmentID: uuid.New(), LessonKey: uuid.New()}},
	{"archive", course.ArchiveCourseWorkflow, courseflow.ActivityArchiveCourse, courseflow.ArchiveInput{CourseID: uuid.New(), InstructorID: uuid.New()}},
	{"issue certificate", course.IssueCertificateWorkflow, courseflow.ActivityIssueCertificate, courseflow.IssueCertificateInput{EnrollmentID: uuid.New(), StudentID: uuid.New()}},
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

func TestWorkflowIDs_AreScopedToTheRequest(t *testing.T) {
	// An enroll run is named for the enrollment id the API generated for the
	// request: one id, one run. A later request (even for the same student and
	// course, such as a re-enrollment after a withdrawal) has a new enrollment id
	// and so a new run.
	a, b := uuid.New(), uuid.New()
	require.Equal(t, "enroll-"+a.String(), courseflow.EnrollWorkflowID(a))
	require.Equal(t, courseflow.EnrollWorkflowID(a), courseflow.EnrollWorkflowID(a), "the same enrollment id is the same run")
	require.NotEqual(t, courseflow.EnrollWorkflowID(a), courseflow.EnrollWorkflowID(b))

	ev := uuid.New()
	require.Equal(t, courseflow.IssueCertificateWorkflowID(ev), courseflow.IssueCertificateWorkflowID(ev), "a redelivered course_completed event names the same workflow")
}
