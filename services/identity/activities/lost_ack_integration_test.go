//go:build integration

package activities_test

import (
	"context"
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

func registerInput(email string) identityflow.RegisterInput {
	return identityflow.RegisterInput{
		UserID: uuid.Must(uuid.NewV7()), Email: email, PasswordHash: "$argon2id$v=19$stub", FullName: "Lost Ack",
		VerifyTokenHash: []byte{9, 9, 9}, VerifyExpiresAt: time.Now().Add(time.Hour),
	}
}

// DoRegister run twice under one Flow, which is what Temporal's retry of the same
// activity looks like to the service.
func TestRegisterUser_RunTwiceCreatesOneUserOneTokenOneEvent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	flow := eventflow.NewFlow()
	in := registerInput("lost@example.com")

	u1, ev1, err := f.svc.DoRegister(ctx, flow, in)
	require.NoError(t, err)
	u2, ev2, err := f.svc.DoRegister(ctx, flow, in)
	require.NoError(t, err)

	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM users WHERE email = ?`, in.Email))
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM email_verification_tokens WHERE user_id = ?`, in.UserID))
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM flow_results`))
	require.NotNil(t, ev1)
	require.Equal(t, ev1.EventID, ev2.EventID, "the same event is returned, not a new one")
	require.Equal(t, ev1.Seq, ev2.Seq)
	require.Equal(t, "identity.user_registered", ev1.EventType)
	require.Equal(t, u1.ID, u2.ID)
	require.Empty(t, u1.PasswordHash, "the password hash is kept out of the result and of flow_results")
	var stored string
	require.NoError(t, f.env.DB.Raw(`SELECT result::text FROM flow_results`).Row().Scan(&stored))
	require.NotContains(t, stored, "argon2")
}

// The activity wrapper turns the service's answer into an Outcome and a rejection
// into a failure Temporal does not retry.
func TestRegisterUser_ActivityReturnsAnOutcomeAndRejectionsAreNotRetryable(t *testing.T) {
	f := newFixture(t)
	var suite testsuite.WorkflowTestSuite
	aenv := suite.NewTestActivityEnvironment()
	aenv.RegisterActivity(f.a.RegisterUser)
	in := registerInput("wrap@example.com")

	v, err := aenv.ExecuteActivity(f.a.RegisterUser, in)
	require.NoError(t, err)
	var out eventflow.Outcome
	require.NoError(t, v.Get(&out))
	require.NotNil(t, out.Event)
	require.Contains(t, string(out.Result), "wrap@example.com")

	dup := registerInput("wrap@example.com")
	_, err = aenv.ExecuteActivity(f.a.RegisterUser, dup)
	require.Error(t, err)
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(err), &ae)
	require.Equal(t, "email_taken", ae.Code)
}

// A different registration of the same email is a rejection, once, with nothing
// written for it.
func TestRegisterUser_ATakenEmailIsARejectionThatWritesNothing(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	_, ev, err := f.svc.DoRegister(ctx, eventflow.NewFlow(), registerInput("taken@example.com"))
	require.NoError(t, err)
	require.NotNil(t, ev)

	_, ev2, err := f.svc.DoRegister(ctx, eventflow.NewFlow(), registerInput("TAKEN@example.com"))
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, "email_taken", ae.Code)
	require.Nil(t, ev2)
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM users`))
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM flow_results`), "a rejected attempt stores no result")
}

// Eight attempts of one activity at once (a timeout starts a retry while the first
// still runs) create one user.
func TestRegisterUser_RacingAttemptsCreateOneUser(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	in := registerInput("race@example.com")
	flow := eventflow.NewFlow()
	var wg sync.WaitGroup
	var rejected atomic.Int32
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, err := f.svc.DoRegister(ctx, flow, in); err != nil {
				rejected.Add(1)
			}
		}()
	}
	wg.Wait()
	require.Zero(t, rejected.Load(), "a racing attempt waits for the first and returns its result")
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM users`))
}

func TestChangeRole_RunTwiceBumpsTheTokenVersionOnce(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	in := registerInput("role@example.com")
	_, _, err := f.svc.DoRegister(ctx, eventflow.NewFlow(), in)
	require.NoError(t, err)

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
	in := registerInput("rename@example.com")
	_, _, err := f.svc.DoRegister(ctx, eventflow.NewFlow(), in)
	require.NoError(t, err)

	flow := eventflow.NewFlow()
	p := identityflow.ProfileInput{UserID: in.UserID, FullName: "Renamed"}
	ev1, err := f.svc.DoUpdateProfile(ctx, flow, p)
	require.NoError(t, err)
	ev2, err := f.svc.DoUpdateProfile(ctx, flow, p)
	require.NoError(t, err)
	require.Equal(t, ev1.Seq, ev2.Seq)
	require.Equal(t, 2, f.count(t, `SELECT count(*) FROM flow_results`)) // the registration and the rename
}
