//go:build integration

package internalapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/identity"
	identityia "github.com/AmeerHussainEmumba/SmartCourse/core/identity/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// What this file checks, against real Postgres and Redis, driving the identity
// service's steps the way the orchestrator does: through the real internal client,
// over HTTP, against the real token middleware and handlers. It replaces the
// activities' lost-ack tests, with the same cases: Temporal runs an activity again
// when its acknowledgement was lost (a worker killed after the commit, a timeout
// while the attempt was still running), so every step must be safe to run twice:
// the second call returns the first call's committed result and changes nothing,
// a registration activates one user and describes one event, a role change bumps
// token_version once, and the Redis write only ever raises the version.

var signingKey = []byte("0123456789abcdef0123456789abcdef")

type fixture struct {
	env *testenv.Env
	svc *identity.Service
	srv *httptest.Server
	c   *internalapi.Client
	n   atomic.Int64
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	env.DB = db
	jwt := config.JWTConfig{SigningKey: "integration-test-signing-key-32-bytes!!", AccessTokenTTL: 15 * time.Minute, RefreshTokenTTL: time.Hour, Issuer: "t"}
	argon := config.Argon2Config{MemoryKiB: 8 * 1024, Iterations: 1, Parallelism: 1, SaltLength: 16, KeyLength: 32}
	svc := identity.NewService(identity.NewRepository(db), env.RDB, jwt, argon, identity.LoggingEmailSender{})

	gin.SetMode(gin.TestMode)
	v, err := internalapi.NewVerifier("identity", internalapi.KeyRing{CurrentID: "k1", Current: signingKey}, "orchestrator")
	require.NoError(t, err)
	r := gin.New()
	identityia.Register(r.Group("/", server.RequireToken(v)), svc)
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	signer, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"identity": {CurrentID: "k1", Current: signingKey}}, 0)
	require.NoError(t, err)
	c, err := internalapi.NewClient(internalapi.ClientConfig{BaseURL: srv.URL, Audience: "identity", Signer: signer})
	require.NoError(t, err)
	return &fixture{env: env, svc: svc, srv: srv, c: c}
}

// freshCtx carries a new activity identity per call (a new workflow step).
func (f *fixture) freshCtx() context.Context {
	n := f.n.Add(1)
	return internalapi.WithIdentity(context.Background(), internalapi.Identity{WorkflowID: "wf-" + uuid.NewString(), RunID: "run", ActivityID: strconv.FormatInt(n, 10), Step: "Step"})
}

// retryCtx is one identity, reused: every call is a retry of the same activity run.
func retryCtx(wf string) context.Context {
	return internalapi.WithIdentity(context.Background(), internalapi.Identity{WorkflowID: wf, RunID: "run", ActivityID: "1", Step: "Step"})
}

func (f *fixture) call(ctx context.Context, path string, in any) (eventflow.Outcome, error) {
	var out eventflow.Outcome
	err := f.c.Call(ctx, path, in, &out)
	return out, err
}

func (f *fixture) count(t *testing.T, q string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, f.env.DB.Raw(q, args...).Row().Scan(&n))
	return n
}

// seed inserts a user with the given status, the way the API's registration saves
// a pending one (the hash is a stub: nothing here logs in).
func (f *fixture) seed(t *testing.T, email, status string) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	require.NoError(t, f.env.DB.Exec(
		`INSERT INTO users (id, email, password_hash, full_name, role, status, token_version) VALUES (?, ?, '$argon2id$v=19$stub', 'Lost Ack', 'student', ?, 1)`,
		id, email, status).Error)
	return id
}

func (f *fixture) status(t *testing.T, id uuid.UUID) string {
	t.Helper()
	var s string
	require.NoError(t, f.env.DB.Raw(`SELECT status FROM users WHERE id = ?`, id).Row().Scan(&s))
	return s
}

// rejection reports the status and code of a non-retryable rejection the client
// returned (what eventflow.Decode turns back into the original AppError).
func rejection(t *testing.T, err error) (int, string) {
	t.Helper()
	var appErr *temporal.ApplicationError
	require.True(t, errors.As(err, &appErr) && appErr.NonRetryable() && appErr.Type() == eventflow.AppErrorType,
		"want a non-retryable %s failure, got %v", eventflow.AppErrorType, err)
	ae, ok := apperrors.As(eventflow.Decode(err))
	require.True(t, ok)
	return ae.HTTPStatus, ae.Code
}

// The same activity run twice (a lost acknowledgement): one activation, one event,
// and the event is built from the row, so the email and name come from Postgres.
func TestActivateUser_RunTwiceActivatesOnceAndKeepsOneEvent(t *testing.T) {
	f := newFixture(t)
	uid := f.seed(t, "lost@example.com", "pending")
	ctx := retryCtx("wf-activate-" + uid.String())
	in := identityflow.ActivateInput{UserID: uid}

	out1, err := f.call(ctx, identityflow.PathActivateUser, in)
	require.NoError(t, err)
	out2, err := f.call(ctx, identityflow.PathActivateUser, in)
	require.NoError(t, err)

	require.Equal(t, "active", f.status(t, uid))
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM flow_results`))
	require.NotNil(t, out1.Event)
	require.Equal(t, out1.Event.EventID, out2.Event.EventID, "the same event is returned, not a new one")
	require.Equal(t, out1.Event.Seq, out2.Event.Seq)
	require.Equal(t, "identity.user_registered", out1.Event.EventType)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(out1.Event.Payload, &payload))
	require.Equal(t, "lost@example.com", payload["email"])
	require.Equal(t, "Lost Ack", payload["full_name"])
	require.Equal(t, "student", payload["role"])
	require.Contains(t, string(out1.Result), uid.String())
	require.NotContains(t, string(out1.Result), "lost@example.com", "the result carries the id, not the email")
	var stored string
	require.NoError(t, f.env.DB.Raw(`SELECT result::text FROM flow_results`).Row().Scan(&stored))
	require.NotContains(t, stored, "argon2", "the password hash is never part of a stored result")
}

// The change is guarded on the pending status: a user that is already active (the
// sweeper starting a finished flow again) or suspended is left as it is and no
// event is described, so nothing is published twice.
func TestActivateUser_OnlyAPendingUserChangesAndOnlyOnceDescribesAnEvent(t *testing.T) {
	f := newFixture(t)
	uid := f.seed(t, "guard@example.com", "pending")
	first, err := f.call(f.freshCtx(), identityflow.PathActivateUser, identityflow.ActivateInput{UserID: uid})
	require.NoError(t, err)
	require.NotNil(t, first.Event)

	again, err := f.call(f.freshCtx(), identityflow.PathActivateUser, identityflow.ActivateInput{UserID: uid}) // a new flow, as the sweeper starts
	require.NoError(t, err)
	require.Nil(t, again.Event, "an already active user describes no event")

	suspended := f.seed(t, "suspended@example.com", "suspended")
	none, err := f.call(f.freshCtx(), identityflow.PathActivateUser, identityflow.ActivateInput{UserID: suspended})
	require.NoError(t, err)
	require.Nil(t, none.Event)
	require.Equal(t, "suspended", f.status(t, suspended), "activation never reinstates a suspended user")
}

// An unknown user is a 404 rejection the workflow does not retry, with nothing
// stored for it.
func TestActivateUser_AnUnknownUserIsANonRetryable404ThatWritesNothing(t *testing.T) {
	f := newFixture(t)
	_, err := f.call(f.freshCtx(), identityflow.PathActivateUser, identityflow.ActivateInput{UserID: uuid.New()})
	status, _ := rejection(t, err)
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, 0, f.count(t, `SELECT count(*) FROM flow_results`), "a rejected attempt stores no result")
}

// Eight attempts of one activity at once (a timeout starts a retry while the first
// still runs) activate once and describe one event.
func TestActivateUser_RacingAttemptsActivateOnce(t *testing.T) {
	f := newFixture(t)
	uid := f.seed(t, "race@example.com", "pending")
	ctx := retryCtx("wf-race-" + uid.String())
	var wg sync.WaitGroup
	var failed atomic.Int32
	seqs := make(chan int64, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := f.call(ctx, identityflow.PathActivateUser, identityflow.ActivateInput{UserID: uid})
			if err != nil || out.Event == nil {
				failed.Add(1)
				return
			}
			seqs <- out.Event.Seq
		}()
	}
	wg.Wait()
	close(seqs)
	require.Zero(t, failed.Load(), "a racing attempt waits for the first and returns its result")
	seen := map[int64]bool{}
	for q := range seqs {
		seen[q] = true
	}
	require.Len(t, seen, 1, "every attempt returned the one event")
	require.Equal(t, "active", f.status(t, uid))
}

func TestChangeRole_RunTwiceBumpsTheTokenVersionOnce(t *testing.T) {
	f := newFixture(t)
	uid := f.seed(t, "role@example.com", "active")
	ctx := retryCtx("wf-role-" + uid.String())
	change := identityflow.RoleChangeInput{TargetUserID: uid, Role: "instructor", Status: "active"}

	out1, err := f.call(ctx, identityflow.PathChangeRole, change)
	require.NoError(t, err)
	out2, err := f.call(ctx, identityflow.PathChangeRole, change)
	require.NoError(t, err)

	var v1, v2 identityflow.RoleChanged
	require.NoError(t, json.Unmarshal(out1.Result, &v1))
	require.NoError(t, json.Unmarshal(out2.Result, &v2))
	require.Equal(t, int16(2), v1.TokenVersion)
	require.Equal(t, v1, v2)
	require.Equal(t, out1.Event.Seq, out2.Event.Seq)
	var tv int
	require.NoError(t, f.env.DB.Raw(`SELECT token_version FROM users WHERE id = ?`, uid).Row().Scan(&tv))
	require.Equal(t, 2, tv, "token_version moved once for a repeated activity")
}

func TestChangeRole_AnUnknownUserIsARejectionWithNoEvent(t *testing.T) {
	f := newFixture(t)
	out, err := f.call(f.freshCtx(), identityflow.PathChangeRole, identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "admin", Status: "active"})
	status, _ := rejection(t, err)
	require.Equal(t, http.StatusNotFound, status)
	require.Nil(t, out.Event)
	require.Equal(t, 0, f.count(t, `SELECT count(*) FROM flow_results`))
}

// The Redis write only raises the stored version: a late or repeated write of an
// older version never reinstates a revoked token.
func TestSetTokenVersion_OnlyEverRaisesTheVersion(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := uuid.New()
	key := auth.TokenVersionRedisKey(id.String())
	get := func() int { v, err := f.env.RDB.Get(ctx, key).Int(); require.NoError(t, err); return v }
	set := func(v int16) {
		var out identityflow.Empty
		require.NoError(t, f.c.Call(f.freshCtx(), identityflow.PathSetSessionVersion, identityflow.TokenVersionInput{UserID: id, Version: v}, &out))
	}

	set(5)
	require.Equal(t, 5, get(), "an absent key is set")
	set(3)
	require.Equal(t, 5, get(), "a lower version is ignored")
	set(5)
	require.Equal(t, 5, get())
	set(6)
	require.Equal(t, 6, get(), "a higher version is written")
}

func TestUpdateProfile_RunTwiceRenamesOnceAndKeepsOneEvent(t *testing.T) {
	f := newFixture(t)
	uid := f.seed(t, "rename@example.com", "active")
	ctx := retryCtx("wf-profile-" + uid.String())
	p := identityflow.ProfileInput{UserID: uid, FullName: "Renamed"}

	out1, err := f.call(ctx, identityflow.PathUpdateProfile, p)
	require.NoError(t, err)
	out2, err := f.call(ctx, identityflow.PathUpdateProfile, p)
	require.NoError(t, err)
	require.Equal(t, out1.Event.Seq, out2.Event.Seq)
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM flow_results`)) // the rename only: the user was seeded
	var name string
	require.NoError(t, f.env.DB.Raw(`SELECT full_name FROM users WHERE id = ?`, uid).Row().Scan(&name))
	require.Equal(t, "Renamed", name)
}

// A request without a valid service token runs no step: no token, a token signed
// with another key and a token for another audience are all refused with 401 and
// the answer never says why.
func TestInternalAPI_RefusesARequestWithoutAValidServiceToken(t *testing.T) {
	f := newFixture(t)
	uid := f.seed(t, "token@example.com", "pending")
	body := `{"UserID":"` + uid.String() + `"}`
	do := func(authz string) int {
		req, err := http.NewRequest(http.MethodPost, f.srv.URL+identityflow.PathActivateUser, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		if authz != "" {
			req.Header.Set("Authorization", authz)
		}
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		return resp.StatusCode
	}
	require.Equal(t, http.StatusUnauthorized, do(""))
	require.Equal(t, http.StatusUnauthorized, do("Bearer not-a-token"))

	other, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"identity": {CurrentID: "k1", Current: []byte("ffffffffffffffffffffffffffffffff")}}, 0)
	require.NoError(t, err)
	require.Equal(t, http.StatusUnauthorized, do("Bearer "+other.Token("identity", internalapi.Binding{Method: http.MethodPost, Path: identityflow.PathActivateUser, Body: []byte(body)})))

	signer, err := internalapi.NewSigner("orchestrator", map[string]internalapi.KeyRing{"identity": {CurrentID: "k1", Current: signingKey}}, 0)
	require.NoError(t, err)
	require.Equal(t, http.StatusUnauthorized, do("Bearer "+signer.Token("course", internalapi.Binding{Method: http.MethodPost, Path: identityflow.PathActivateUser, Body: []byte(body)})))

	require.Equal(t, "pending", f.status(t, uid), "a refused request ran no step")
	require.Equal(t, 0, f.count(t, `SELECT count(*) FROM flow_results`))
}
