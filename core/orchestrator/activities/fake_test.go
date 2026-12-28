package activities_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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
	// onCall runs (under the lock) after each call is recorded and before it
	// is answered.
	onCall func(path string)
	// published holds the events the publish tests hand off, appended under
	// mu, so onCall can see what was handed off before a call.
	published []eventflow.EventInput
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
	if _, err := f.v.Verify(token[7:], internalapi.BindingOf(r, raw)); err != nil {
		w.WriteHeader(401)
		return
	}
	body := json.RawMessage(raw)
	f.mu.Lock()
	f.calls = append(f.calls, call{Path: r.URL.Path, Body: body, Identity: internalapi.Identity{
		WorkflowID: r.Header.Get(internalapi.HeaderWorkflowID), RunID: r.Header.Get(internalapi.HeaderRunID), ActivityID: r.Header.Get(internalapi.HeaderActivityID), Step: r.Header.Get(internalapi.HeaderStep),
	}})
	if f.onCall != nil {
		f.onCall(r.URL.Path)
	}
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
