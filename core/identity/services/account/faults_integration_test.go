//go:build integration

package account_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	accountsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/account"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/dbfault"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/identitytest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// What this file checks, against real Postgres and Redis:
//   - a statement of signup, resend, verify or reset that fails answers 503
//     (the client retries) and commits nothing; for the anonymous mail
//     routes no mail is queued either;
//   - the races between finding a link and locking it: the signup cleaned
//     up, the link used or replaced, the user activated meanwhile all answer
//     "link invalid" (400), never a 500 or a second activation;
//   - Verify starts the activation without waiting, and a failed start is
//     returned;
//   - a queue that cannot take the mail does not change the answer.
// dbfault makes the chosen statement fail or runs a concurrent change at an
// exact point.

type faultFixture struct {
	db     *gorm.DB
	other  *gorm.DB // a second connection, for the concurrent changes
	kit    *identitytest.Kit
	faults *dbfault.Faults
}

func faultSetup(t *testing.T) faultFixture {
	t.Helper()
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	f := faultFixture{db: db, other: env.ServiceDB(t, "identity"), kit: identitytest.New(t, db, env.RDB)}
	f.faults = dbfault.Install(t, db)
	return f
}

func (f faultFixture) lastLink(t *testing.T) mail.Link {
	t.Helper()
	require.NotEmpty(t, f.kit.Queue.Jobs)
	var l mail.Link
	require.NoError(t, json.Unmarshal(f.kit.Queue.Jobs[len(f.kit.Queue.Jobs)-1].Payload, &l))
	return l
}

func (f faultFixture) count(t *testing.T, q string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.Raw(q, args...).Row().Scan(&n))
	return n
}

func unavailable(t *testing.T, err error) {
	t.Helper()
	ae, ok := apperrors.As(err)
	require.True(t, ok, "an AppError: %v", err)
	require.Equal(t, http.StatusServiceUnavailable, ae.HTTPStatus, "%v", err)
}

// fail runs call with stmt failing and returns its error.
func (f faultFixture) fail(t *testing.T, stmt string, call func() error) error {
	t.Helper()
	f.faults.Fail(stmt)
	err := call()
	hits := f.faults.Hits()
	f.faults.Clear()
	require.Positive(t, hits, "the statement %q ran", stmt)
	return err
}

func TestRegisterAndResend_AFailedStatementIs503AndQueuesNoMail(t *testing.T) {
	f := faultSetup(t)
	ctx := context.Background()

	err := f.fail(t, "insert into users", func() error { return f.kit.Accounts.Register(ctx, "a@example.com") })
	unavailable(t, err)
	require.Zero(t, f.count(t, `SELECT count(*) FROM users`))
	require.Empty(t, f.kit.Queue.Jobs)

	err = f.fail(t, "insert into email_verification_tokens", func() error { return f.kit.Accounts.Register(ctx, "a@example.com") })
	unavailable(t, err)
	require.Zero(t, f.count(t, `SELECT count(*) FROM users`), "the user and the link commit together")
	require.Empty(t, f.kit.Queue.Jobs)

	// A repeat signup of a pending address reads the user it collides with.
	require.NoError(t, f.kit.Accounts.Register(ctx, "a@example.com"))
	jobs := len(f.kit.Queue.Jobs)
	err = f.fail(t, "where u.email =", func() error { return f.kit.Accounts.Register(ctx, "a@example.com") })
	unavailable(t, err)
	require.Len(t, f.kit.Queue.Jobs, jobs)

	for _, stmt := range []string{"where u.email =", "insert into email_verification_tokens"} {
		err = f.fail(t, stmt, func() error { return f.kit.Accounts.Resend(ctx, "a@example.com") })
		unavailable(t, err)
		require.Len(t, f.kit.Queue.Jobs, jobs, "no mail when the link was not saved")
	}
}

func TestVerify_AFailedStatementIs503AndLeavesTheSignupPending(t *testing.T) {
	f := faultSetup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "v@example.com"))
	link := f.lastLink(t)
	for _, stmt := range []string{
		"select user_id, created_at from email_verification_tokens", // FindLink, before the transaction
		"select 1 from users where id",
		"from email_verification_tokens where user_id = $1 and token_hash", // LockLink
		"update users set password_hash",
	} {
		t.Run(stmt, func(t *testing.T) {
			err := f.fail(t, stmt, func() error {
				err := f.kit.Accounts.Verify(ctx, link.Token, "password123", "V")
				return err
			})
			unavailable(t, err)
			require.Equal(t, 0, f.count(t, `SELECT count(*) FROM users WHERE password_hash IS NOT NULL`))
		})
	}
	require.NoError(t, f.kit.Accounts.Verify(ctx, link.Token, "password123", "V"))
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM users WHERE status = 'active'`))
}

func TestVerify_RacesWithTheLinkAnswerLinkInvalid(t *testing.T) {
	ctx := context.Background()
	t.Run("the signup was cleaned up after the link was found", func(t *testing.T) {
		f := faultSetup(t)
		require.NoError(t, f.kit.Accounts.Register(ctx, "gone@example.com"))
		link := f.lastLink(t)
		f.faults.Before("select 1 from users where id", func() {
			require.NoError(t, f.other.Exec(`DELETE FROM users WHERE email = 'gone@example.com'`).Error)
		})
		err := f.kit.Accounts.Verify(ctx, link.Token, "password123", "G")
		require.ErrorIs(t, err, domain.ErrLinkInvalid)
	})
	t.Run("the link was used after it was found", func(t *testing.T) {
		f := faultSetup(t)
		require.NoError(t, f.kit.Accounts.Register(ctx, "used@example.com"))
		link := f.lastLink(t)
		f.faults.Before("select 1 from email_verification_tokens where user_id", func() {
			require.NoError(t, f.other.Exec(`DELETE FROM email_verification_tokens`).Error)
		})
		err := f.kit.Accounts.Verify(ctx, link.Token, "password123", "U")
		require.ErrorIs(t, err, domain.ErrLinkInvalid)
		require.Equal(t, 0, f.count(t, `SELECT count(*) FROM users WHERE password_hash IS NOT NULL`))
	})
	t.Run("the user was activated after the link was found", func(t *testing.T) {
		f := faultSetup(t)
		require.NoError(t, f.kit.Accounts.Register(ctx, "act@example.com"))
		link := f.lastLink(t)
		require.NoError(t, f.db.Exec(`UPDATE users SET password_hash = 'h', full_name = 'A'`).Error)
		f.faults.Before("select 1 from users where id", func() {
			require.NoError(t, f.other.Exec(`UPDATE users SET status = 'active'`).Error)
		})
		err := f.kit.Accounts.Verify(ctx, link.Token, "password123", "A")
		require.ErrorIs(t, err, domain.ErrLinkInvalid)
		require.Empty(t, f.kit.Flows.Events(), "no second activation")
	})
}

// recordingStarter is a workflow starter that records its starts and answers
// err.
type recordingStarter struct {
	err    error
	starts *[]startCall
}

type startCall struct {
	name, id    string
	retryFailed bool
}

func (r recordingStarter) Start(_ context.Context, name, id string, _ any, opts ...eventflow.StartOption) error {
	*r.starts = append(*r.starts, startCall{name: name, id: id, retryFailed: eventflow.ResolveStartOptions(opts...).RetryFailed})
	return r.err
}

// Verify starts the activation (activate-USERID, RetryFailedRuns) and returns
// at once; a start Temporal refuses is Verify's error.
func TestVerify_StartsTheActivationAndReturnsTheStartsError(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	kit := identitytest.New(t, db, env.RDB)
	ctx := context.Background()
	var starts []startCall
	build := func(err error) *accountsvc.Service {
		return accountsvc.NewService(db, kit.Entries, env.RDB, kit.Queue, recordingStarter{err: err, starts: &starts}, identitytest.Argon(), auth.NewArgonGate(identitytest.Argon()))
	}

	require.NoError(t, kit.Accounts.Register(ctx, "slow@example.com"))
	var l mail.Link
	require.NoError(t, json.Unmarshal(kit.Queue.Jobs[len(kit.Queue.Jobs)-1].Payload, &l))

	require.NoError(t, build(nil).Verify(ctx, l.Token, "password123", "Slow"))
	var uid string
	require.NoError(t, db.Raw(`SELECT id::text FROM users WHERE email = 'slow@example.com'`).Row().Scan(&uid))
	require.Equal(t, []startCall{{name: identityflow.ActivateWorkflowName, id: "activate-" + uid, retryFailed: true}}, starts)
	var status string
	require.NoError(t, db.Raw(`SELECT status FROM users`).Row().Scan(&status))
	require.Equal(t, "pending", status, "Verify does not wait: the started run activates")

	boom := apperrors.ErrUnavailable.Wrap(errors.New("temporal unreachable"))
	err := build(boom).Verify(ctx, l.Token, "password123", "Slow")
	require.ErrorIs(t, err, boom, "a second click with Temporal down is the starter's error")

	err = accountsvc.NewService(db, kit.Entries, env.RDB, kit.Queue, nil, identitytest.Argon(), auth.NewArgonGate(identitytest.Argon())).Verify(ctx, l.Token, "password123", "Slow")
	require.ErrorIs(t, err, apperrors.ErrUnavailable, "no starter: 503")
}

// The mail queue being down is logged; the signup is saved and the answer is
// the same as for any address (the user can ask for the link again).
type downQueue struct{}

func (downQueue) Enqueue(context.Context, asynqx.Job) (asynqx.Result, error) {
	return asynqx.Result{}, errors.New("queues redis down")
}

func TestRegister_AQueueOutageDoesNotChangeTheAnswer(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	kit := identitytest.New(t, db, env.RDB)
	svc := accountsvc.NewService(db, kit.Entries, env.RDB, downQueue{}, kit.Flows, identitytest.Argon(), auth.NewArgonGate(identitytest.Argon()))
	require.NoError(t, svc.Register(context.Background(), "q@example.com"))
	var n int
	require.NoError(t, db.Raw(`SELECT count(*) FROM email_verification_tokens`).Row().Scan(&n))
	require.Equal(t, 1, n)
}

// A cancelled request stops at the password hash with a 503, before the
// transaction.
func TestVerify_ACancelledRequestIs503BeforeAnyWrite(t *testing.T) {
	f := faultSetup(t)
	require.NoError(t, f.kit.Accounts.Register(context.Background(), "c@example.com"))
	link := f.lastLink(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := f.kit.Accounts.Verify(ctx, link.Token, "password123", "C")
	require.Error(t, err)
	require.Equal(t, 0, f.count(t, `SELECT count(*) FROM users WHERE password_hash IS NOT NULL`))
}

func TestReset_AFailedStatementIs503AndChangesNothing(t *testing.T) {
	f := faultSetup(t)
	ctx := context.Background()
	require.NoError(t, f.kit.Accounts.Register(ctx, "r@example.com"))
	err := f.kit.Accounts.Verify(ctx, f.lastLink(t).Token, "old-password", "R")
	require.NoError(t, err)
	_, err = f.kit.Sessions.Login(ctx, "r@example.com", "old-password", "10.0.0.1")
	require.NoError(t, err)

	jobs := len(f.kit.Queue.Jobs)
	for _, stmt := range []string{"where u.email =", "insert into password_reset_tokens"} {
		err := f.fail(t, stmt, func() error { return f.kit.Accounts.RequestReset(ctx, "r@example.com") })
		unavailable(t, err)
		require.Len(t, f.kit.Queue.Jobs, jobs)
	}
	require.NoError(t, f.kit.Accounts.RequestReset(ctx, "r@example.com"))
	reset := f.lastLink(t)

	for _, stmt := range []string{
		"select user_id, created_at from password_reset_tokens",
		"select 1 from users where id",
		"from password_reset_tokens where user_id = $1 and token_hash",
		"select id from sessions where user_id",
		"update users set password_hash",
		"delete from password_reset_tokens where user_id",
		"delete from sessions where user_id",
	} {
		t.Run(stmt, func(t *testing.T) {
			err := f.fail(t, stmt, func() error { return f.kit.Accounts.ConfirmReset(ctx, reset.Token, "new-password") })
			unavailable(t, err)
			require.Equal(t, 1, f.count(t, `SELECT count(*) FROM sessions`), "no session ended")
			_, err = f.kit.Sessions.Login(ctx, "r@example.com", "old-password", "10.0.0.2")
			require.NoError(t, err, "the old password still works")
			require.NoError(t, f.db.Exec(`DELETE FROM sessions WHERE id NOT IN (SELECT id FROM sessions ORDER BY created_at LIMIT 1)`).Error)
		})
	}
	require.NoError(t, f.kit.Accounts.ConfirmReset(ctx, reset.Token, "new-password"))
}

func TestConfirmReset_RacesAnswerLinkInvalid(t *testing.T) {
	ctx := context.Background()
	prepare := func(t *testing.T, f faultFixture, email string) mail.Link {
		require.NoError(t, f.kit.Accounts.Register(ctx, email))
		err := f.kit.Accounts.Verify(ctx, f.lastLink(t).Token, "old-password", "R")
		require.NoError(t, err)
		require.NoError(t, f.kit.Accounts.RequestReset(ctx, email))
		return f.lastLink(t)
	}
	t.Run("the user was removed after the link was found", func(t *testing.T) {
		f := faultSetup(t)
		reset := prepare(t, f, "rm@example.com")
		f.faults.Before("select 1 from users where id", func() {
			require.NoError(t, f.other.Exec(`DELETE FROM users`).Error)
		})
		require.ErrorIs(t, f.kit.Accounts.ConfirmReset(ctx, reset.Token, "new-password"), domain.ErrLinkInvalid)
	})
	t.Run("the link was used after it was found", func(t *testing.T) {
		f := faultSetup(t)
		reset := prepare(t, f, "lu@example.com")
		f.faults.Before("select 1 from password_reset_tokens where user_id", func() {
			require.NoError(t, f.other.Exec(`DELETE FROM password_reset_tokens`).Error)
		})
		require.ErrorIs(t, f.kit.Accounts.ConfirmReset(ctx, reset.Token, "new-password"), domain.ErrLinkInvalid)
		_, err := f.kit.Sessions.Login(ctx, "lu@example.com", "old-password", "10.0.0.1")
		require.NoError(t, err)
	})
}
