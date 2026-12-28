//go:build integration

package account_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	identityjobs "github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs"
	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/identitytest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

type fixture struct {
	db  *gorm.DB
	kit *identitytest.Kit
}

func setup(t *testing.T) fixture {
	t.Helper()
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	return fixture{db: db, kit: identitytest.New(t, db, env.RDB)}
}

// lastLink is the token of the last queued link mail.
func (f fixture) lastLink(t *testing.T) mail.Link {
	t.Helper()
	require.NotEmpty(t, f.kit.Queue.Jobs, "no mail queued")
	var l mail.Link
	require.NoError(t, json.Unmarshal(f.kit.Queue.Jobs[len(f.kit.Queue.Jobs)-1].Payload, &l))
	return l
}

func (f fixture) scalar(t *testing.T, q string, args ...any) string {
	t.Helper()
	var s string
	require.NoError(t, f.db.Raw(q, args...).Row().Scan(&s))
	return s
}

func TestSignupThenVerify_ActivatesWithOneEvent(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, " Ada@Example.com "))
	require.Equal(t, "pending", f.scalar(t, `SELECT status FROM users WHERE email = 'ada@example.com'`))
	require.Equal(t, "0", f.scalar(t, `SELECT count(*) FROM users WHERE password_hash IS NOT NULL OR full_name IS NOT NULL`), "signup stores the email only")
	l := f.lastLink(t)
	require.Equal(t, mail.KindVerify, l.Kind)

	require.NoError(t, f.kit.Accounts.Verify(ctx, l.Token, "correct horse battery", "Ada Lovelace"))
	require.Equal(t, "active", f.scalar(t, `SELECT status FROM users`))
	require.Equal(t, "0", f.scalar(t, `SELECT count(*) FROM email_verification_tokens`), "the activation deleted the used link")
	evs := f.kit.Flows.Events()
	require.Len(t, evs, 1)
	require.Equal(t, domain.EventUserActivated, evs[0].EventType)
	var st domain.UserState
	require.NoError(t, json.Unmarshal(evs[0].Payload, &st))
	require.Equal(t, domain.UserState{UserID: st.UserID, Email: "ada@example.com", FullName: "Ada Lovelace", Role: "student", Status: "active"}, st)
	require.NotZero(t, evs[0].Seq)

	// The link is gone now: a further click is invalid.
	err := f.kit.Accounts.Verify(ctx, l.Token, "another password", "Someone")
	require.ErrorIs(t, err, domain.ErrLinkInvalid)
}

// A repeat signup and a resend replace the link (the old one stops working);
// the answers never differ by address.
// A name of spaces only is refused (400) before anything changes; a name is
// stored trimmed.
func TestVerify_BlankNameIsRefused(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "blank@example.com"))
	token := f.lastLink(t).Token
	err := f.kit.Accounts.Verify(ctx, token, "password123", "   ")
	ae, ok := apperrors.As(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, apperrors.ErrValidation.Code, ae.Code)
	require.Equal(t, "0", f.scalar(t, `SELECT count(*) FROM users WHERE email = 'blank@example.com' AND password_hash IS NOT NULL`))
	err = f.kit.Accounts.Verify(ctx, token, "password123", "  Ann  ")
	require.NoError(t, err)
	require.Equal(t, "Ann", f.scalar(t, `SELECT full_name FROM users WHERE email = 'blank@example.com'`))
}

func TestRepeatSignupAndResend_ReplaceTheLink(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "b@example.com"))
	first := f.lastLink(t)
	require.NoError(t, f.kit.Accounts.Register(ctx, "b@example.com"))
	second := f.lastLink(t)
	require.NotEqual(t, first.Token, second.Token)
	require.NoError(t, f.kit.Accounts.Resend(ctx, "b@example.com"))
	third := f.lastLink(t)
	require.Equal(t, "1", f.scalar(t, `SELECT count(*) FROM email_verification_tokens`))
	err := f.kit.Accounts.Verify(ctx, first.Token, "password123", "B")
	require.ErrorIs(t, err, domain.ErrLinkInvalid)
	err = f.kit.Accounts.Verify(ctx, third.Token, "password123", "B")
	require.NoError(t, err)

	// An active account: signup and resend queue nothing and still succeed.
	n := len(f.kit.Queue.Jobs)
	require.NoError(t, f.kit.Accounts.Register(ctx, "b@example.com"))
	require.NoError(t, f.kit.Accounts.Resend(ctx, "b@example.com"))
	require.NoError(t, f.kit.Accounts.Resend(ctx, "nobody@example.com"))
	require.Len(t, f.kit.Queue.Jobs, n)
}

func TestVerify_ExpiredLinkIs410AndCleanupRemovesTheSignup(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "late@example.com"))
	l := f.lastLink(t)
	require.NoError(t, f.db.Exec(`UPDATE email_verification_tokens SET created_at = now() - interval '25 hours'`).Error)
	err := f.kit.Accounts.Verify(ctx, l.Token, "password123", "Late")
	require.ErrorIs(t, err, domain.ErrLinkExpired)
	n, err := f.kit.Users.CleanupExpiredSignups(ctx, 100)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	require.Equal(t, "0", f.scalar(t, `SELECT count(*) FROM users`))
	// Signing up again starts fresh.
	require.NoError(t, f.kit.Accounts.Register(ctx, "late@example.com"))
}

// A resend pushes the cleanup back: the link's created_at is what ages.
// A signup racing the cleanup of the expired signup holding the same address:
// the insert is refused by the old row, which the cleanup deletes before the
// signup can lock it. The signup inserts again (202 and a link), not 503.
func TestRegister_RacingTheCleanupOfTheOldSignup(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "race@example.com"))
	old := f.scalar(t, `SELECT id FROM users WHERE email = 'race@example.com'`)

	// The cleanup has locked the old signup and is about to delete it.
	tx := f.db.Begin()
	defer tx.Rollback()
	require.NoError(t, tx.Exec(`SELECT 1 FROM users WHERE id = ? FOR UPDATE`, old).Error)
	done := make(chan error, 1)
	go func() { done <- f.kit.Accounts.Register(ctx, "race@example.com") }()
	require.Eventually(t, func() bool {
		var n int
		// A row-lock wait is a transactionid lock, whose database column is
		// NULL, so no database filter (the test container is ours alone).
		require.NoError(t, f.db.Raw(`SELECT count(*) FROM pg_locks WHERE NOT granted`).Row().Scan(&n))
		return n > 0
	}, 10*time.Second, 20*time.Millisecond, "the signup waits for the old row")
	require.NoError(t, tx.Exec(`DELETE FROM users WHERE id = ?`, old).Error)
	require.NoError(t, tx.Commit().Error)

	require.NoError(t, <-done)
	require.Equal(t, "1", f.scalar(t, `SELECT count(*) FROM users WHERE email = 'race@example.com' AND status = 'pending'`))
	require.NotEqual(t, old, f.scalar(t, `SELECT id FROM users WHERE email = 'race@example.com'`))
	require.Equal(t, "1", f.scalar(t, `SELECT count(*) FROM email_verification_tokens`), "the new signup has its link")
	require.NotEmpty(t, f.lastLink(t).Token)
}

func TestCleanup_ResendPushesTheDeleteBack(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "c@example.com"))
	require.NoError(t, f.db.Exec(`UPDATE email_verification_tokens SET created_at = now() - interval '25 hours'`).Error)
	require.NoError(t, f.kit.Accounts.Resend(ctx, "c@example.com"))
	n, err := f.kit.Users.CleanupExpiredSignups(ctx, 100)
	require.NoError(t, err)
	require.Zero(t, n)
}

// A second click while activation runs (the first click saved the password
// and the workflow had not finished) joins the activation and keeps the
// password set by the first click.
func TestVerify_SecondClickJoinsTheActivationAndKeepsThePassword(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "d@example.com"))
	l := f.lastLink(t)
	// Simulate a first click whose workflow never ran: credentials saved, still pending.
	hash, err := auth.HashPassword(identitytest.Argon(), "first-password")
	require.NoError(t, err)
	require.NoError(t, f.db.Exec(`UPDATE users SET password_hash = ?, full_name = 'First' WHERE email = 'd@example.com'`, hash).Error)

	require.NoError(t, f.kit.Accounts.Verify(ctx, l.Token, "second-password", "Second"))
	require.Equal(t, "First", f.scalar(t, `SELECT full_name FROM users`))
	tok, err := f.kit.Sessions.Login(ctx, "d@example.com", "first-password", "10.0.0.1")
	require.NoError(t, err)
	require.NotEmpty(t, tok.AccessToken)
}

// Verify starts the activation and returns without waiting for it: while the
// run is held the user stays pending (login answers 401), a second click joins
// the running run (the password of the first click stands), and Release
// activates.
func TestVerify_StartsTheActivationWithoutWaiting(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.kit.Flows.Hold(identityflow.ActivateWorkflowName)
	require.NoError(t, f.kit.Accounts.Register(ctx, "held@example.com"))
	l := f.lastLink(t)

	require.NoError(t, f.kit.Accounts.Verify(ctx, l.Token, "first-password", "Held"))
	require.Equal(t, "pending", f.scalar(t, `SELECT status FROM users`), "Verify returned before the activation ran")
	require.Empty(t, f.kit.Flows.Events())
	uid := uuid.MustParse(f.scalar(t, `SELECT id::text FROM users`))
	wfID := identityflow.ActivateWorkflowID(uid)
	st, err := f.kit.Flows.Lookup(ctx, wfID)
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowRunning, st.State)
	_, err = f.kit.Sessions.Login(ctx, "held@example.com", "first-password", "10.0.0.1")
	require.ErrorIs(t, err, domain.ErrInvalidCredentials, "login is the status read: 401 until active")

	// A second click on the same link (still there: the activation step deletes
	// it) joins the run and keeps the first password.
	require.NoError(t, f.kit.Accounts.Verify(ctx, l.Token, "second-password", "Second"))
	require.Equal(t, "Held", f.scalar(t, `SELECT full_name FROM users`))
	require.Equal(t, "pending", f.scalar(t, `SELECT status FROM users`))

	require.NoError(t, f.kit.Flows.Release(wfID))
	require.Equal(t, "active", f.scalar(t, `SELECT status FROM users`))
	require.Len(t, f.kit.Flows.Events(), 1, "one activation, one event")
	_, err = f.kit.Sessions.Login(ctx, "held@example.com", "first-password", "10.0.0.1")
	require.NoError(t, err)
}

// A run that ended without activating (failed, terminated) is started again by
// the next click: Verify starts with RetryFailedRuns, as the sweeper does.
func TestVerify_RestartsAFailedActivation(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.kit.Flows.Hold(identityflow.ActivateWorkflowName)
	require.NoError(t, f.kit.Accounts.Register(ctx, "failed@example.com"))
	l := f.lastLink(t)
	require.NoError(t, f.kit.Accounts.Verify(ctx, l.Token, "password123", "Failed"))
	uid := uuid.MustParse(f.scalar(t, `SELECT id::text FROM users`))
	wfID := identityflow.ActivateWorkflowID(uid)

	f.kit.Flows.Fail(wfID)
	st, err := f.kit.Flows.Lookup(ctx, wfID)
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowFailed, st.State)
	require.Equal(t, "pending", f.scalar(t, `SELECT status FROM users`))

	require.NoError(t, f.kit.Accounts.Verify(ctx, l.Token, "password123", "Failed"))
	st, err = f.kit.Flows.Lookup(ctx, wfID)
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowRunning, st.State, "the failed run was started again")
	require.NoError(t, f.kit.Flows.Release(wfID))
	require.Equal(t, "active", f.scalar(t, `SELECT status FROM users`))
}

// The stuck-activation job restarts activation for a verified, still pending
// user.
func TestRestartStuckActivations(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "e@example.com"))
	hash, _ := auth.HashPassword(identitytest.Argon(), "password123")
	require.NoError(t, f.db.Exec(`UPDATE users SET password_hash = ?, full_name = 'E'`, hash).Error)
	n, err := f.kit.Users.RestartStuckActivations(ctx, 10)
	require.NoError(t, err)
	require.Zero(t, n, "inside the grace the click's own request still owns the start")
	require.NoError(t, f.db.Exec(`UPDATE email_verification_tokens SET created_at = now() - interval '3 minutes'`).Error)
	n, err = f.kit.Users.RestartStuckActivations(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, "active", f.scalar(t, `SELECT status FROM users`))
}

// failingStarts is a flow runner whose starts fail, as with Temporal down.
type failingStarts struct{ usersvc.Flows }

func (failingStarts) Start(context.Context, string, string, any, ...eventflow.StartOption) error {
	return errors.New("temporal unavailable")
}

// restartJob is identity-worker's identity:restart-activations job over users,
// reporting into stuck.
func restartJob(t *testing.T, f fixture, users *usersvc.Service, stuck prometheus.Gauge) libjobs.Job {
	t.Helper()
	cfg := &config.Config{Jobs: config.JobsConfig{PendingUsersInterval: time.Minute, PruneInterval: time.Hour}}
	js, err := identityjobs.Scheduled(users, f.kit.Sessions, cfg, stuck)
	require.NoError(t, err)
	for _, j := range js {
		if j.Name == "identity:restart-activations" {
			return j
		}
	}
	t.Fatal("no identity:restart-activations job")
	return libjobs.Job{}
}

// identity_pending_users_stale is what the restart job found past the grace on
// its last tick: also when Temporal refuses the restart (the case the
// IdentityPendingUsersStale alert is for), and back to 0 once the user is
// active.
func TestRestartActivationsJob_SetsTheStaleGauge(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	stuck := prometheus.NewGauge(prometheus.GaugeOpts{Name: "stale_test"})
	require.NoError(t, f.kit.Accounts.Register(ctx, "g@example.com"))
	hash, _ := auth.HashPassword(identitytest.Argon(), "password123")
	require.NoError(t, f.db.Exec(`UPDATE users SET password_hash = ?, full_name = 'G'`, hash).Error)

	down := restartJob(t, f, usersvc.NewService(f.db, f.kit.Entries, failingStarts{f.kit.Flows}), stuck)
	require.NoError(t, down.Run(ctx))
	require.Zero(t, testutil.ToFloat64(stuck), "inside the grace nobody is stuck")

	require.NoError(t, f.db.Exec(`UPDATE email_verification_tokens SET created_at = now() - interval '3 minutes'`).Error)
	require.Error(t, down.Run(ctx))
	require.Equal(t, 1.0, testutil.ToFloat64(stuck), "a failed restart still reports the stuck user")

	up := restartJob(t, f, f.kit.Users, stuck)
	require.NoError(t, up.Run(ctx))
	require.Equal(t, 1.0, testutil.ToFloat64(stuck), "the tick that restarts the user found it stuck")
	require.Equal(t, "active", f.scalar(t, `SELECT status FROM users`))
	require.NoError(t, up.Run(ctx))
	require.Zero(t, testutil.ToFloat64(stuck))

	require.NoError(t, restartJob(t, f, f.kit.Users, nil).Run(ctx), "metrics off: no gauge")
}

// Every identity flow locks the user row before a link row. A click on the
// link (Verify) waits on the user lock without holding the link, so a
// transaction that holds the user and then takes the link, as a signup, a
// resend or the activation step does, gets it at once: no deadlock.
func TestVerify_LocksTheUserBeforeTheLink(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "order@example.com"))
	l := f.lastLink(t)

	tx := f.db.Begin()
	defer tx.Rollback()
	require.NoError(t, tx.Exec(`SELECT 1 FROM users WHERE email = 'order@example.com' FOR UPDATE`).Error)

	done := make(chan error, 1)
	go func() {
		err := f.kit.Accounts.Verify(ctx, l.Token, "password123", "Order")
		done <- err
	}()
	// Wait until Verify is blocked on a lock.
	require.Eventually(t, func() bool {
		var n int
		require.NoError(t, f.db.Raw(`SELECT count(*) FROM pg_locks WHERE NOT granted`).Row().Scan(&n))
		return n > 0
	}, 10*time.Second, 20*time.Millisecond)

	require.NoError(t, tx.Exec(`SET LOCAL lock_timeout = '2s'`).Error)
	require.NoError(t, tx.Exec(`SELECT 1 FROM email_verification_tokens t JOIN users u ON u.id = t.user_id
		WHERE u.email = 'order@example.com' FOR UPDATE OF t`).Error, "the link is free while Verify waits for the user")
	require.NoError(t, tx.Commit().Error)
	require.NoError(t, <-done)
	require.Equal(t, "active", f.scalar(t, `SELECT status FROM users`))
}

// The reset confirmation takes the same order: user, then link.
func TestConfirmReset_LocksTheUserBeforeTheLink(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "rorder@example.com"))
	err := f.kit.Accounts.Verify(ctx, f.lastLink(t).Token, "old-password", "R")
	require.NoError(t, err)
	require.NoError(t, f.kit.Accounts.RequestReset(ctx, "rorder@example.com"))
	reset := f.lastLink(t)

	tx := f.db.Begin()
	defer tx.Rollback()
	require.NoError(t, tx.Exec(`SELECT 1 FROM users WHERE email = 'rorder@example.com' FOR UPDATE`).Error)
	done := make(chan error, 1)
	go func() { done <- f.kit.Accounts.ConfirmReset(ctx, reset.Token, "new-password") }()
	require.Eventually(t, func() bool {
		var n int
		require.NoError(t, f.db.Raw(`SELECT count(*) FROM pg_locks WHERE NOT granted`).Row().Scan(&n))
		return n > 0
	}, 10*time.Second, 20*time.Millisecond)
	require.NoError(t, tx.Exec(`SET LOCAL lock_timeout = '2s'`).Error)
	require.NoError(t, tx.Exec(`SELECT 1 FROM password_reset_tokens FOR UPDATE`).Error, "the link is free while the confirmation waits for the user")
	require.NoError(t, tx.Commit().Error)
	require.NoError(t, <-done)
}

func TestPasswordReset_SetsThePasswordAndEndsEverySession(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "r@example.com"))
	err := f.kit.Accounts.Verify(ctx, f.lastLink(t).Token, "old-password", "R")
	require.NoError(t, err)
	tok, err := f.kit.Sessions.Login(ctx, "r@example.com", "old-password", "10.0.0.1")
	require.NoError(t, err)

	require.NoError(t, f.kit.Accounts.RequestReset(ctx, "r@example.com"))
	reset := f.lastLink(t)
	require.Equal(t, mail.KindReset, reset.Kind)
	require.NoError(t, f.kit.Accounts.RequestReset(ctx, "unknown@example.com"), "the same answer for any email")

	uid, sid, err := auth.ParseAccessToken(f.kit.JWT, tok.AccessToken)
	require.NoError(t, err)
	look, err := f.kit.Entries.Read(ctx, uid, sid)
	require.NoError(t, err)
	require.True(t, look.Found, "the session's entry exists before the reset")

	require.NoError(t, f.kit.Accounts.ConfirmReset(ctx, reset.Token, "new-password"))
	require.Equal(t, "0", f.scalar(t, `SELECT count(*) FROM sessions`))
	look, err = f.kit.Entries.Read(ctx, uid, sid)
	require.NoError(t, err)
	require.False(t, look.Found, "the reset deleted the session's entry in Redis too")
	_, err = f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
	require.ErrorIs(t, err, domain.ErrRefreshInvalid)
	_, err = f.kit.Sessions.Login(ctx, "r@example.com", "old-password", "10.0.0.1")
	require.ErrorIs(t, err, domain.ErrInvalidCredentials)
	_, err = f.kit.Sessions.Login(ctx, "r@example.com", "new-password", "10.0.0.1")
	require.NoError(t, err)
	// The link is single-use.
	require.ErrorIs(t, f.kit.Accounts.ConfirmReset(ctx, reset.Token, "third-password"), domain.ErrLinkInvalid)
}

func TestPasswordReset_ExpiredLinkIsRefused(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "x@example.com"))
	err := f.kit.Accounts.Verify(ctx, f.lastLink(t).Token, "old-password", "X")
	require.NoError(t, err)
	require.NoError(t, f.kit.Accounts.RequestReset(ctx, "x@example.com"))
	tok := f.lastLink(t).Token
	require.NoError(t, f.db.Exec(`UPDATE password_reset_tokens SET created_at = now() - interval '2 hours'`).Error)
	err = f.kit.Accounts.ConfirmReset(ctx, tok, "new-password")
	ae, ok := apperrors.As(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, domain.ErrLinkInvalid.Code, ae.Code)
	n, err := f.kit.Users.PruneResetLinks(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

// The per-address mail budget stops sending silently after 5 an hour.
func TestMailBudget_StopsSilently(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	for range 5 {
		require.NoError(t, f.kit.Accounts.Register(ctx, "spam@example.com"))
	}
	require.Len(t, f.kit.Queue.Jobs, 5)
	mailed := f.lastLink(t)
	// Past the budget nothing changes: the last mailed link keeps working, so a
	// flood for someone else's address cannot kill the link they were sent.
	for range 3 {
		require.NoError(t, f.kit.Accounts.Register(ctx, "spam@example.com"))
	}
	require.Len(t, f.kit.Queue.Jobs, 5)
	err := f.kit.Accounts.Verify(ctx, mailed.Token, "password123", "Spam")
	require.NoError(t, err)
}
