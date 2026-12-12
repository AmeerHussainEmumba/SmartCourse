//go:build integration

package activities_test

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/activities"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identityflow"
)

// What this file checks, against real Postgres and Redis: Temporal runs an
// activity again when its acknowledgement was lost (a worker killed after the
// commit, a timeout that fired while the attempt was still running). The identity
// activities are written to be safe to run twice: the second run returns the first
// run's committed result and changes nothing, so a registration creates one user
// and one event, a role change bumps token_version once, and the Redis write only
// ever raises the version.

type fixture struct {
	env *testenv.Env
	svc *identity.Service
	a   *activities.Activities
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	jwt := config.JWTConfig{SigningKey: "integration-test-signing-key-32-bytes!!", AccessTokenTTL: 15 * time.Minute, RefreshTokenTTL: time.Hour, Issuer: "t"}
	argon := config.Argon2Config{MemoryKiB: 8 * 1024, Iterations: 1, Parallelism: 1, SaltLength: 16, KeyLength: 32}
	svc := identity.NewService(identity.NewRepository(db), env.RDB, jwt, argon, identity.LoggingEmailSender{})
	env.DB = db
	return &fixture{env: env, svc: svc, a: activities.New(svc)}
}

func (f *fixture) count(t *testing.T, q string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, f.env.DB.Raw(q, args...).Row().Scan(&n))
	return n
}

// seeded is a user row the tests insert directly, in the state they need.
type seeded struct {
	UserID uuid.UUID
	Email  string
}

// seed inserts a user with the given status, the way the API's registration saves
// a pending one (the hash is a stub: nothing here logs in).
func (f *fixture) seed(t *testing.T, email, status string) seeded {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	require.NoError(t, f.env.DB.Exec(
		`INSERT INTO users (id, email, password_hash, full_name, role, status, token_version) VALUES (?, ?, '$argon2id$v=19$stub', 'Lost Ack', 'student', ?, 1)`,
		id, email, status).Error)
	return seeded{UserID: id, Email: email}
}

func (f *fixture) status(t *testing.T, id uuid.UUID) string {
	t.Helper()
	var s string
	require.NoError(t, f.env.DB.Raw(`SELECT status FROM users WHERE id = ?`, id).Row().Scan(&s))
	return s
}

// DoActivateUser run twice under one Flow, which is what Temporal's retry of the
// same activity looks like to the service: one activation, one event, and the
// event is built from the row, so the email and name come from Postgres.
func TestActivateUser_RunTwiceActivatesOnceAndKeepsOneEvent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	u := f.seed(t, "lost@example.com", "pending")
	flow := eventflow.NewFlow()

	ev1, err := f.svc.DoActivateUser(ctx, flow, u.UserID)
	require.NoError(t, err)
	ev2, err := f.svc.DoActivateUser(ctx, flow, u.UserID)
	require.NoError(t, err)

	require.Equal(t, "active", f.status(t, u.UserID))
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM flow_results`))
	require.NotNil(t, ev1)
	require.Equal(t, ev1.EventID, ev2.EventID, "the same event is returned, not a new one")
	require.Equal(t, ev1.Seq, ev2.Seq)
	require.Equal(t, "identity.user_registered", ev1.EventType)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(ev1.Payload, &payload))
	require.Equal(t, "lost@example.com", payload["email"])
	require.Equal(t, "Lost Ack", payload["full_name"])
	require.Equal(t, "student", payload["role"])
	var stored string
	require.NoError(t, f.env.DB.Raw(`SELECT result::text FROM flow_results`).Row().Scan(&stored))
	require.NotContains(t, stored, "argon2", "the password hash is never part of a stored result")
}

// The activity wrapper turns the service's answer into an Outcome and an unknown
// user into a failure Temporal does not retry.
func TestActivateUser_ActivityReturnsAnOutcomeAndAnUnknownUserIsNotRetryable(t *testing.T) {
	f := newFixture(t)
	var suite testsuite.WorkflowTestSuite
	aenv := suite.NewTestActivityEnvironment()
	aenv.RegisterActivity(f.a.ActivateUser)
	u := f.seed(t, "wrap@example.com", "pending")

	v, err := aenv.ExecuteActivity(f.a.ActivateUser, identityflow.ActivateInput{UserID: u.UserID})
	require.NoError(t, err)
	var out eventflow.Outcome
	require.NoError(t, v.Get(&out))
	require.NotNil(t, out.Event)
	require.Contains(t, string(out.Result), u.UserID.String())
	require.NotContains(t, string(out.Result), "wrap@example.com", "the result carries the id, not the email")

	_, err = aenv.ExecuteActivity(f.a.ActivateUser, identityflow.ActivateInput{UserID: uuid.New()})
	require.Error(t, err)
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(err), &ae)
	require.Equal(t, 404, ae.HTTPStatus)
}

// The change is guarded on the pending status: a user that is already active (the
// sweeper starting a finished flow again) or suspended is left as it is and no
// event is described, so nothing is published twice.
func TestActivateUser_OnlyAPendingUserChangesAndOnlyOnceDescribesAnEvent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	u := f.seed(t, "guard@example.com", "pending")
	ev, err := f.svc.DoActivateUser(ctx, eventflow.NewFlow(), u.UserID)
	require.NoError(t, err)
	require.NotNil(t, ev)

	again, err := f.svc.DoActivateUser(ctx, eventflow.NewFlow(), u.UserID) // a new flow, as the sweeper starts
	require.NoError(t, err)
	require.Nil(t, again, "an already active user describes no event")

	suspended := f.seed(t, "suspended@example.com", "suspended")
	none, err := f.svc.DoActivateUser(ctx, eventflow.NewFlow(), suspended.UserID)
	require.NoError(t, err)
	require.Nil(t, none)
	require.Equal(t, "suspended", f.status(t, suspended.UserID), "activation never reinstates a suspended user")
}

// An unknown user is a rejection, once, with nothing stored for it.
func TestActivateUser_AnUnknownUserIsARejectionThatWritesNothing(t *testing.T) {
	f := newFixture(t)
	ev, err := f.svc.DoActivateUser(context.Background(), eventflow.NewFlow(), uuid.New())
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, 404, ae.HTTPStatus)
	require.Nil(t, ev)
	require.Equal(t, 0, f.count(t, `SELECT count(*) FROM flow_results`), "a rejected attempt stores no result")
}

// Eight attempts of one activity at once (a timeout starts a retry while the first
// still runs) activate once and describe one event.
func TestActivateUser_RacingAttemptsActivateOnce(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	u := f.seed(t, "race@example.com", "pending")
	flow := eventflow.NewFlow()
	var wg sync.WaitGroup
	var failed atomic.Int32
	seqs := make(chan int64, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ev, err := f.svc.DoActivateUser(ctx, flow, u.UserID)
			if err != nil || ev == nil {
				failed.Add(1)
				return
			}
			seqs <- ev.Seq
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
	require.Equal(t, "active", f.status(t, u.UserID))
}

func TestChangeRole_RunTwiceBumpsTheTokenVersionOnce(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	in := f.seed(t, "role@example.com", "active")

	flow := eventflow.NewFlow()
	change := identityflow.RoleChangeInput{TargetUserID: in.UserID, Role: "instructor", Status: "active"}
	v1, ev1, err := f.svc.DoChangeRole(ctx, flow, change)
	require.NoError(t, err)
	v2, ev2, err := f.svc.DoChangeRole(ctx, flow, change)
	require.NoError(t, err)

	require.Equal(t, int16(2), v1.TokenVersion)
	require.Equal(t, v1, v2)
	require.Equal(t, ev1.Seq, ev2.Seq)
	var tv int
	require.NoError(t, f.env.DB.Raw(`SELECT token_version FROM users WHERE id = ?`, in.UserID).Row().Scan(&tv))
	require.Equal(t, 2, tv, "token_version moved once for a repeated activity")
}

func TestChangeRole_AnUnknownUserIsARejectionWithNoEvent(t *testing.T) {
	f := newFixture(t)
	_, ev, err := f.svc.DoChangeRole(context.Background(), eventflow.NewFlow(), identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "admin", Status: "active"})
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, 404, ae.HTTPStatus)
	require.Nil(t, ev)
	require.Equal(t, 0, f.count(t, `SELECT count(*) FROM flow_results`))
}

// The Redis write only raises the stored version: a late or repeated write of an
// older version never reinstates a revoked token.
func TestSeedTokenVersion_OnlyEverRaisesTheVersion(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := uuid.New()
	key := auth.TokenVersionRedisKey(id.String())
	get := func() int { v, err := f.env.RDB.Get(ctx, key).Int(); require.NoError(t, err); return v }

	require.NoError(t, f.svc.SeedTokenVersion(ctx, id, 5))
	require.Equal(t, 5, get(), "an absent key is set")
	require.NoError(t, f.svc.SeedTokenVersion(ctx, id, 3))
	require.Equal(t, 5, get(), "a lower version is ignored")
	require.NoError(t, f.svc.SeedTokenVersion(ctx, id, 5))
	require.Equal(t, 5, get())
	require.NoError(t, f.svc.SeedTokenVersion(ctx, id, 6))
	require.Equal(t, 6, get(), "a higher version is written")
}

func TestUpdateProfile_RunTwiceRenamesOnceAndKeepsOneEvent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	in := f.seed(t, "rename@example.com", "active")

	flow := eventflow.NewFlow()
	p := identityflow.ProfileInput{UserID: in.UserID, FullName: "Renamed"}
	ev1, err := f.svc.DoUpdateProfile(ctx, flow, p)
	require.NoError(t, err)
	ev2, err := f.svc.DoUpdateProfile(ctx, flow, p)
	require.NoError(t, err)
	require.Equal(t, ev1.Seq, ev2.Seq)
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM flow_results`)) // the rename only: the user was seeded
}
