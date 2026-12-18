package activities_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/activities"
	publishwf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/publish"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

var key = []byte("0123456789abcdef0123456789abcdef")

// fakeCourse stands in for course-api's internal listener: it checks the token
// like the real one, records every call (path, body, identity headers) and answers
// from a table.
type fakeCourse struct {
	mu      sync.Mutex
	calls   []call
	answers map[string]answer
	v       *internalapi.Verifier
	// fail5xx makes the first n calls of a path answer 500 before it answers as
	// configured (a step that fails and then succeeds on retry).
	fail5xx map[string]int
}

type call struct {
	Path     string
	Body     json.RawMessage
	Identity internalapi.Identity
}

type answer struct {
	Status int
	Body   string
}

func newFakeCourse(t *testing.T, answers map[string]answer) (*fakeCourse, *activities.Publish) {
	t.Helper()
	f, c := newFakeCourseClient(t, answers)
	return f, activities.NewPublish(c)
}

// newFakeCourseClient is a fake course internal API (it checks the service token)
// and a client for it.
func newFakeCourseClient(t *testing.T, answers map[string]answer) (*fakeCourse, *internalapi.Client) {
	t.Helper()
	return newFakeClient(t, "course", answers)
}

// newFakeClient is a fake internal API of the service named audience (it checks
// the service token for that audience) and a client for it.
func newFakeClient(t *testing.T, audience string, answers map[string]answer) (*fakeCourse, *internalapi.Client) {
	t.Helper()
	ring := internalapi.KeyRing{CurrentID: "k1", Current: key}
	v, err := internalapi.NewVerifier(audience, ring, "orchestrator")
	require.NoError(t, err)
	f := &fakeCourse{answers: answers, v: v}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	signer, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{audience: ring}, 0)
	require.NoError(t, err)
	c, err := internalapi.NewClient(internalapi.ClientConfig{BaseURL: srv.URL, Audience: audience, Signer: signer, Timeout: 5 * time.Second})
	require.NoError(t, err)
	return f, c
}

func (f *fakeCourse) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	token := r.Header.Get("Authorization")
	if len(token) < 8 {
		w.WriteHeader(401)
		return
	}
	raw, _ := io.ReadAll(r.Body)
	if _, err := f.v.Verify(token[7:], internalapi.Binding{Method: r.Method, Path: r.URL.Path, Body: raw}); err != nil {
		w.WriteHeader(401)
		return
	}
	body := json.RawMessage(raw)
	f.mu.Lock()
	f.calls = append(f.calls, call{Path: r.URL.Path, Body: body, Identity: internalapi.Identity{
		WorkflowID: r.Header.Get(internalapi.HeaderWorkflowID), RunID: r.Header.Get(internalapi.HeaderRunID), ActivityID: r.Header.Get(internalapi.HeaderActivityID), Step: r.Header.Get(internalapi.HeaderStep),
	}})
	a, ok := f.answers[r.URL.Path]
	if f.fail5xx[r.URL.Path] > 0 {
		f.fail5xx[r.URL.Path]--
		a, ok = answer{500, `{"code":"internal","message":"boom"}`}, true
	}
	f.mu.Unlock()
	if !ok {
		a = answer{200, `{}`}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(a.Status)
	_, _ = w.Write([]byte(a.Body))
}

func (f *fakeCourse) paths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		out = append(out, c.Path)
	}
	return out
}

// Run the publish workflow in Temporal's test environment with the real
// activities, which call the fake course service over HTTP. Registering them by
// the contract's names, as the worker does, is part of what is tested.
func runWorkflow(t *testing.T, a *activities.Publish, in publishflow.PublishWorkflowInput) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	reg := func(name string, fn any) { env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name}) }
	reg(publishflow.ActivityValidateMetadata, a.ValidateMetadata)
	reg(publishflow.ActivityVerifyAssets, a.VerifyAssets)
	reg(publishflow.ActivityComputeMetadata, a.ComputeMetadata)
	reg(publishflow.ActivityBuildOutline, a.BuildOutline)
	reg(publishflow.ActivityIndexSearch, a.IndexSearch)
	reg(publishflow.ActivityWarmCache, a.WarmCache)
	reg(publishflow.ActivityPromoteAndPublish, a.PromoteAndPublish)
	reg(publishflow.ActivityMarkPublishFailed, a.MarkPublishFailed)
	reg(publishflow.ActivityCleanupFailedPublish, a.CleanupFailedPublish)
	reg(publishflow.ActivityReleaseStalePublish, a.ReleaseStalePublish)
	// The detached publish workflow the event is handed to: record, do not publish.
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflowOptions(eventflow.PublishEventWorkflowName))
	env.RegisterActivityWithOptions(func(eventflow.EventInput) error { return nil }, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.ExecuteWorkflow(publishwf.PublishCourseWorkflow, in)
	return env
}

func input() publishflow.PublishWorkflowInput {
	return publishflow.PublishWorkflowInput{CourseID: uuid.New(), VersionID: uuid.New(), Title: "Go"}
}

func outlineJSON(in publishflow.PublishWorkflowInput) string {
	b, _ := json.Marshal(publishflow.PublishOutline{CourseID: in.CourseID, VersionID: in.VersionID, VersionNumber: 1})
	return string(b)
}

// The whole publish graph over HTTP: every step is a call to its path, in the order
// of the graph, each activity with its own identity (so a retry of one activity
// gets its stored answer and another activity never does), all under one workflow.
func TestPublishWorkflow_HappyPath_CallsEveryStepOfTheCourseServiceOnce(t *testing.T) {
	in := input()
	f, a := newFakeCourse(t, map[string]answer{
		publishflow.PathBuildOutline:      {200, outlineJSON(in)},
		publishflow.PathPromoteAndPublish: {200, `{"event":null}`},
	})

	env := runWorkflow(t, a, in)

	require.NoError(t, env.GetWorkflowError())
	got := f.paths()
	require.ElementsMatch(t, []string{
		publishflow.PathValidateMetadata, publishflow.PathVerifyAssets, publishflow.PathComputeMetadata, publishflow.PathBuildOutline,
		publishflow.PathIndexSearch, publishflow.PathWarmCache, publishflow.PathPromoteAndPublish,
	}, got)
	require.Equal(t, publishflow.PathValidateMetadata, got[0])
	require.Equal(t, publishflow.PathPromoteAndPublish, got[len(got)-1], "the promote is last")
	seen := map[string]bool{}
	for _, c := range f.calls {
		require.True(t, c.Identity.Valid(), c.Path)
		require.False(t, seen[c.Identity.Key()], "two activities shared an identity: %s", c.Identity.Key())
		seen[c.Identity.Key()] = true
	}
}

// A step that fails with a reason (422 step_failed) ends the publish: the failure
// is recorded with MarkPublishFailed (the reason travels as the activity's error
// message, as before), the leftovers are cleaned, and the workflow returns the
// original error.
func TestPublishWorkflow_AStepFailure_IsRecordedAndCleanedUp(t *testing.T) {
	in := input()
	f, a := newFakeCourse(t, map[string]answer{
		publishflow.PathValidateMetadata:  {422, `{"code":"step_failed","message":"validation_failed: title is required","details":{"failure_type":"PublishFailure"}}`},
		publishflow.PathMarkPublishFailed: {200, `{"event":null}`},
	})

	env := runWorkflow(t, a, in)

	require.Error(t, env.GetWorkflowError())
	require.Contains(t, env.GetWorkflowError().Error(), "validation_failed: title is required")
	require.Equal(t, []string{publishflow.PathValidateMetadata, publishflow.PathMarkPublishFailed, publishflow.PathCleanupFailedPublish}, f.paths())
	var marked publishflow.MarkFailedRequest
	require.NoError(t, json.Unmarshal(f.calls[1].Body, &marked))
	require.Equal(t, in.VersionID, marked.VersionID)
	require.Equal(t, "validation_failed: title is required", marked.Reason, "the reason the course service gave is the one recorded")
	require.Equal(t, publishflow.ActivityValidateMetadata, marked.FailedActivity)
}

// An event a step describes is handed to the publish workflow.
func TestPublishWorkflow_PromoteEventIsHandedOff(t *testing.T) {
	in := input()
	ev := eventflow.EventInput{EventID: uuid.New(), EventType: "course.course_published", AggregateType: "course", AggregateID: in.CourseID, SchemaVersion: 1, Payload: json.RawMessage(`{}`), Seq: 3}
	evJSON, _ := json.Marshal(publishflow.EventResponse{Event: &ev})
	_, a := newFakeCourse(t, map[string]answer{
		publishflow.PathBuildOutline:      {200, outlineJSON(in)},
		publishflow.PathPromoteAndPublish: {200, string(evJSON)},
	})
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	reg := func(name string, fn any) { env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name}) }
	reg(publishflow.ActivityValidateMetadata, a.ValidateMetadata)
	reg(publishflow.ActivityVerifyAssets, a.VerifyAssets)
	reg(publishflow.ActivityComputeMetadata, a.ComputeMetadata)
	reg(publishflow.ActivityBuildOutline, a.BuildOutline)
	reg(publishflow.ActivityIndexSearch, a.IndexSearch)
	reg(publishflow.ActivityWarmCache, a.WarmCache)
	reg(publishflow.ActivityPromoteAndPublish, a.PromoteAndPublish)
	reg(publishflow.ActivityMarkPublishFailed, a.MarkPublishFailed)
	reg(publishflow.ActivityCleanupFailedPublish, a.CleanupFailedPublish)
	published := make(chan eventflow.EventInput, 1)
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflowOptions(eventflow.PublishEventWorkflowName))
	env.RegisterActivityWithOptions(func(e eventflow.EventInput) error { published <- e; return nil }, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})

	env.ExecuteWorkflow(publishwf.PublishCourseWorkflow, in)

	require.NoError(t, env.GetWorkflowError())
	select {
	case got := <-published:
		require.Equal(t, ev.EventID, got.EventID)
	default:
		t.Fatal("the course_published event was not handed to the publish workflow")
	}
}
