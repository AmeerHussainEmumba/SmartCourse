package internalapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

var testKey = []byte("0123456789abcdef0123456789abcdef")

func newClient(t *testing.T, url string, mod ...func(*internalapi.ClientConfig)) *internalapi.Client {
	t.Helper()
	s, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"course": {CurrentID: "k1", Current: testKey}}, 0)
	require.NoError(t, err)
	cfg := internalapi.ClientConfig{BaseURL: url, Audience: "course", Signer: s}
	for _, m := range mod {
		m(&cfg)
	}
	c, err := internalapi.NewClient(cfg)
	require.NoError(t, err)
	return c
}

func ctxWithIdentity() context.Context {
	return internalapi.WithIdentity(context.Background(), internalapi.Identity{WorkflowID: "wf", RunID: "run", ActivityID: "7", Step: "Enroll"})
}

func TestCall_SendsTokenIdentityAndActorAndDecodesTheAnswer(t *testing.T) {
	v, _ := internalapi.NewVerifier("course", internalapi.KeyRing{CurrentID: "k1", Current: testKey}, "orchestrator")
	actor := uuid.New()
	var got http.Header
	var body map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		require.Equal(t, "/internal/v1/x", r.URL.Path)
		_, err := v.Verify(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "),
			internalapi.BindingOf(r, raw))
		require.NoError(t, err)
		_ = json.NewEncoder(w).Encode(map[string]string{"ok": "yes"})
	}))
	defer srv.Close()
	var out map[string]string
	ctx := eventflow.WithActor(ctxWithIdentity(), actor)

	require.NoError(t, newClient(t, srv.URL).Call(ctx, "/internal/v1/x", map[string]string{"a": "b"}, &out))

	require.Equal(t, "yes", out["ok"])
	require.Equal(t, "b", body["a"])
	require.Equal(t, "wf", got.Get(internalapi.HeaderWorkflowID))
	require.Equal(t, "run", got.Get(internalapi.HeaderRunID))
	require.Equal(t, "7", got.Get(internalapi.HeaderActivityID))
	require.Equal(t, "Enroll", got.Get(internalapi.HeaderStep))
	require.Equal(t, actor.String(), got.Get(internalapi.HeaderActor))
}

func TestCall_WithoutAFlowIdentityIsRefusedBeforeAnyRequest(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	defer srv.Close()
	err := newClient(t, srv.URL).Call(context.Background(), "/x", struct{}{}, nil)
	require.Error(t, err)
	require.False(t, called)
}

func answer(status int, body string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
}

func appErr(t *testing.T, err error) *temporal.ApplicationError {
	t.Helper()
	var a *temporal.ApplicationError
	require.True(t, errors.As(err, &a), "want an ApplicationError, got %T: %v", err, err)
	return a
}

// A 4xx is the owning service saying no: a non-retryable rejection with the
// status and code the flows already use, which eventflow.Decode turns back into
// the original AppError for the API.
func TestCall_OtherClientErrorsAreFinal(t *testing.T) {
	for _, status := range []int{400, 404, 410, 412} {
		srv := answer(status, `{"code":"x","message":"y"}`)
		err := newClient(t, srv.URL).Call(ctxWithIdentity(), "/x", struct{}{}, nil)
		srv.Close()
		require.True(t, appErr(t, err).NonRetryable(), status)
	}
}

func TestCall_A4xxIsANonRetryableRejectionWithItsStatusAndCode(t *testing.T) {
	srv := answer(409, `{"code":"course_full","message":"This course is full."}`)
	defer srv.Close()

	err := newClient(t, srv.URL).Call(ctxWithIdentity(), "/x", struct{}{}, nil)

	a := appErr(t, err)
	require.True(t, a.NonRetryable())
	require.Equal(t, eventflow.AppErrorType, a.Type())
	decoded := eventflow.Decode(err)
	require.Contains(t, decoded.Error(), "course_full")
}

// A 409 standing in for a step's refusal with a reserved status (server.Handle)
// stays final but gives the caller the step's own status back.
func TestCall_A409StandingInForAReservedStatusRestoresIt(t *testing.T) {
	srv := answer(409, `{"code":"rate_limited","message":"Too many.","original_status":429}`)
	defer srv.Close()

	err := newClient(t, srv.URL).Call(ctxWithIdentity(), "/x", struct{}{}, nil)

	require.True(t, appErr(t, err).NonRetryable())
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(err), &ae)
	require.Equal(t, 429, ae.HTTPStatus)
	require.Equal(t, "rate_limited", ae.Code)
}

// 422 step_failed is a step that failed with a reason the workflow records: it
// stays retryable (the retry policy of the activity decides), as the activities
// were before they moved behind HTTP.
func TestCall_StepFailedIsARetryableErrorCarryingTheReasonAndType(t *testing.T) {
	srv := answer(422, `{"code":"step_failed","message":"validation_failed: title is required","details":{"failure_type":"PublishFailure"}}`)
	defer srv.Close()

	a := appErr(t, newClient(t, srv.URL).Call(ctxWithIdentity(), "/x", struct{}{}, nil))

	require.False(t, a.NonRetryable())
	require.Equal(t, "PublishFailure", a.Type())
	require.Equal(t, "validation_failed: title is required", a.Message())
}

func TestCall_5xxBusyAnswersAndRefusedTokensAreRetryable(t *testing.T) {
	for name, status := range map[string]int{"500": 500, "503": 503, "401": 401, "403": 403, "408": 408, "423": 423, "425": 425, "429": 429} {
		srv := answer(status, `{"code":"x","message":"y"}`)
		err := newClient(t, srv.URL).Call(ctxWithIdentity(), "/x", struct{}{}, nil)
		srv.Close()
		require.Error(t, err, name)
		var a *temporal.ApplicationError
		if errors.As(err, &a) {
			require.False(t, a.NonRetryable(), name)
		}
	}
}

func TestCall_ATimeoutIsAnErrorAndDoesNotHang(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)
	c := newClient(t, srv.URL, func(cfg *internalapi.ClientConfig) { cfg.Timeout = 150 * time.Millisecond })
	start := time.Now()

	err := c.Call(ctxWithIdentity(), "/x", struct{}{}, nil)

	require.Error(t, err)
	require.Less(t, time.Since(start), 2*time.Second)
}

func TestCall_TheAnswerIsCapped(t *testing.T) {
	srv := answer(200, `{"big":"`+strings.Repeat("x", 4096)+`"}`)
	defer srv.Close()
	c := newClient(t, srv.URL, func(cfg *internalapi.ClientConfig) { cfg.MaxResponseBytes = 64 })
	var out map[string]string
	require.Error(t, c.Call(ctxWithIdentity(), "/x", struct{}{}, &out), "a truncated answer must not decode as a success")
}

func TestNewClient_RequiresItsParts(t *testing.T) {
	_, err := internalapi.NewClient(internalapi.ClientConfig{})
	require.Error(t, err)
}

// The token binds the path Call is given, so a base URL with a path prefix (sent
// but not signed, refused on every call) is rejected up front.
func TestNewClient_RefusesABaseURLWithAPath(t *testing.T) {
	s, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"course": {CurrentID: "k1", Current: testKey}}, 0)
	require.NoError(t, err)
	for _, u := range []string{"http://course-api:8191/prefix", "http://course-api:8191?x=1", "course-api:8191"} {
		_, err := internalapi.NewClient(internalapi.ClientConfig{BaseURL: u, Audience: "course", Signer: s})
		require.Error(t, err, u)
	}
	for _, u := range []string{"http://course-api:8191", "http://course-api:8191/"} {
		_, err := internalapi.NewClient(internalapi.ClientConfig{BaseURL: u, Audience: "course", Signer: s})
		require.NoError(t, err, u)
	}
}
