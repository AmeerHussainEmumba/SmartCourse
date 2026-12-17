package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
)

var key = []byte("0123456789abcdef0123456789abcdef")

type in struct {
	Name string `json:"name" binding:"required"`
}
type out struct {
	Key, Workflow, Actor string
}

func router(t *testing.T, fn func(context.Context, step.Flow, in) (out, error)) (*gin.Engine, *internalapi.Signer) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	ring := internalapi.KeyRing{CurrentID: "k1", Current: key}
	v, err := internalapi.NewVerifier("course", ring, "orchestrator")
	require.NoError(t, err)
	s, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"course": ring}, 0)
	require.NoError(t, err)
	r := gin.New()
	g := r.Group("/internal/v1", server.RequireToken(v))
	g.POST("/step", server.Handle(fn))
	return r, s
}

// tok makes a token for the POST of body to the test route.
func tok(s *internalapi.Signer, aud string, body any) string {
	b, _ := json.Marshal(body)
	return s.Token(aud, internalapi.Binding{Method: http.MethodPost, Path: "/internal/v1/step", Body: b})
}

func do(r *gin.Engine, token string, headers map[string]string, body any) *httptest.ResponseRecorder {
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/internal/v1/step", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

var ids = map[string]string{internalapi.HeaderWorkflowID: "wf", internalapi.HeaderRunID: "run", internalapi.HeaderActivityID: "3", internalapi.HeaderStep: "Enroll"}

func ok(_ context.Context, f step.Flow, i in) (out, error) {
	return out{Key: f.Key, Workflow: f.WorkflowID}, nil
}

func TestRequireToken_NoTokenAndBadTokenAre401_AndTheStepDoesNotRun(t *testing.T) {
	ran := false
	r, s := router(t, func(context.Context, step.Flow, in) (out, error) { ran = true; return out{}, nil })
	require.Equal(t, 401, do(r, "", ids, in{Name: "x"}).Code)
	require.Equal(t, 401, do(r, "not-a-token", ids, in{Name: "x"}).Code)
	require.Equal(t, 401, do(r, tok(s, "identity", in{Name: "x"}), ids, in{Name: "x"}).Code, "a token for another service")
	require.False(t, ran)
}

func TestHandle_ValidTokenRunsTheStepUnderTheCallersIdentity(t *testing.T) {
	var gotActor uuid.UUID
	r, s := router(t, func(ctx context.Context, f step.Flow, i in) (out, error) {
		gotActor, _ = eventflow.ActorFrom(ctx)
		return out{Key: f.Key, Workflow: f.WorkflowID, Actor: gotActor.String()}, nil
	})
	actor := uuid.New()
	h := map[string]string{internalapi.HeaderActor: actor.String()}
	for k, v := range ids {
		h[k] = v
	}

	w := do(r, tok(s, "course", in{Name: "x"}), h, in{Name: "x"})

	require.Equal(t, 200, w.Code, w.Body.String())
	var o out
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &o))
	require.Equal(t, "wf/run/3", o.Key, "step.Run keys its stored result on the activity's identity")
	require.Equal(t, "wf", o.Workflow)
	require.Equal(t, actor, gotActor)
}

func TestHandle_MissingIdentityHeadersAndBadBodyAre400(t *testing.T) {
	r, s := router(t, ok)
	require.Equal(t, 400, do(r, tok(s, "course", in{Name: "x"}), nil, in{Name: "x"}).Code)
	require.Equal(t, 400, do(r, tok(s, "course", map[string]string{}), ids, map[string]string{}).Code)
}

func TestHandle_ErrorsMapToTheirAnswers(t *testing.T) {
	cases := map[string]struct {
		err    error
		status int
		code   string
	}{
		"rejection keeps status and code": {apperrors.New(409, "course_full", "full"), 409, "course_full"},
		"step failure is 422":             {&server.StepFailed{Reason: "validation_failed: x", FailureType: "PublishFailure"}, 422, internalapi.CodeStepFailed},
		"anything else is 500":            {errors.New("pq: password authentication failed for user svc_course"), 500, "internal"},
	}
	for name, c := range cases {
		r, s := router(t, func(context.Context, step.Flow, in) (out, error) { return out{}, c.err })
		w := do(r, tok(s, "course", in{Name: "x"}), ids, in{Name: "x"})
		require.Equal(t, c.status, w.Code, name)
		require.Contains(t, w.Body.String(), c.code, name)
		require.NotContains(t, w.Body.String(), "password", name+": the text of an unexpected error must not leak")
	}
}

// A step that refuses with a status the client reads as "transport" (429, 423,
// 403...) is answered as a final 409 keeping its code.
func TestHandle_ReservedStatusesBecomeAFinal409(t *testing.T) {
	for _, st := range []int{401, 403, 408, 423, 425, 429} {
		r, s := router(t, func(context.Context, step.Flow, in) (out, error) {
			return out{}, apperrors.New(st, "busy_thing", "no")
		})
		w := do(r, tok(s, "course", in{Name: "x"}), ids, in{Name: "x"})
		require.Equal(t, http.StatusConflict, w.Code, st)
		require.Contains(t, w.Body.String(), `"busy_thing"`, st)
	}
}

// A valid token for another request (here: another body) is refused before the
// step runs.
func TestRequireToken_ATokenForAnotherRequestIs401(t *testing.T) {
	r, s := router(t, ok)
	require.Equal(t, 401, do(r, tok(s, "course", in{Name: "other"}), ids, in{Name: "x"}).Code)
}
