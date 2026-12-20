//go:build integration

package session_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/dbfault"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// What this file checks: when one statement of a login, refresh or logout
// fails, the caller gets a 503 to retry (not a 401 that would sign the user
// out, nor a 500) and nothing is committed: no half-made session, the refresh
// token is not rotated and stays usable, a logged-out session still exists.
// dbfault makes the chosen statement fail.

func httpStatus(t *testing.T, err error) int {
	t.Helper()
	ae, ok := apperrors.As(err)
	require.True(t, ok, "an AppError: %v", err)
	return ae.HTTPStatus
}

func TestLogin_AFailedStatementInTheTransactionIs503AndMakesNoSession(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	ctx := context.Background()
	uid := f.activeUser(t, "lf@example.com", "password123", domain.RoleStudent)
	for _, stmt := range []string{
		"select 1 from users where id",
		"insert into sessions",
		"select id from sessions where user_id",
	} {
		t.Run(stmt, func(t *testing.T) {
			faults.Fail(stmt)
			_, err := f.kit.Sessions.Login(ctx, "lf@example.com", "password123", "10.0.0.9")
			hits := faults.Hits()
			faults.Clear()
			require.Positive(t, hits)
			require.Equal(t, http.StatusServiceUnavailable, httpStatus(t, err), "%v", err)
			require.Zero(t, f.count(t, `SELECT count(*) FROM sessions WHERE user_id = ?`, uid))
		})
	}
}

// Past the session cap the oldest session is ended in the same transaction;
// if that delete fails the new session is not made either.
func TestLogin_ACapDeleteFailureKeepsTheOldSessions(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	ctx := context.Background()
	uid := f.activeUser(t, "cap@example.com", "password123", domain.RoleStudent)
	for range f.kit.Session.MaxPerUser {
		_, err := f.kit.Sessions.Login(ctx, "cap@example.com", "password123", "10.0.0.9")
		require.NoError(t, err)
	}
	faults.Fail("delete from sessions where id in")
	_, err := f.kit.Sessions.Login(ctx, "cap@example.com", "password123", "10.0.0.9")
	faults.Clear()
	require.Equal(t, http.StatusServiceUnavailable, httpStatus(t, err))
	require.Equal(t, f.kit.Session.MaxPerUser, f.count(t, `SELECT count(*) FROM sessions WHERE user_id = ?`, uid))
}

// A read of the user that fails before the password check is answered as an
// internal error (see the report: login maps it to 500, not 503).
func TestLogin_AFailedUserReadIsAnError(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	f.activeUser(t, "rd@example.com", "password123", domain.RoleStudent)
	faults.Fail("where u.email =")
	_, err := f.kit.Sessions.Login(context.Background(), "rd@example.com", "password123", "10.0.0.9")
	faults.Clear()
	require.Error(t, err)
	require.NotErrorIs(t, err, domain.ErrInvalidCredentials, "an outage is never a wrong password")
}

func TestRefresh_AFailedStatementIs503AndTheTokenStaysUsable(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	ctx := context.Background()
	f.activeUser(t, "rf@example.com", "password123", domain.RoleStudent)
	tok, err := f.kit.Sessions.Login(ctx, "rf@example.com", "password123", "10.0.0.9")
	require.NoError(t, err)
	for _, stmt := range []string{
		"rotated_at from sessions where id = $1", // the unlocked read: first
		"rotated_at from sessions where id = $1 for update",
		"select 1 from users where id",
		"update sessions set current_hash",
	} {
		t.Run(stmt, func(t *testing.T) {
			faults.Fail(stmt)
			_, err := f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
			hits := faults.Hits()
			faults.Clear()
			require.Positive(t, hits)
			require.Equal(t, http.StatusServiceUnavailable, httpStatus(t, err), "%v", err)
		})
	}
	// Nothing was rotated: the original token still refreshes.
	_, err = f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
	require.NoError(t, err)
}

// A reused token ends the session; if ending it fails, the answer is 503 (the
// client retries) and the session is still there for the retry to end.
func TestRefresh_AFailedEndOfAReusedTokenIs503(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	ctx := context.Background()
	uid := f.activeUser(t, "ru@example.com", "password123", domain.RoleStudent)
	tok, err := f.kit.Sessions.Login(ctx, "ru@example.com", "password123", "10.0.0.9")
	require.NoError(t, err)
	_, err = f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
	require.NoError(t, err)

	faults.Fail("delete from sessions where id = $1")
	_, err = f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
	faults.Clear()
	require.Equal(t, http.StatusServiceUnavailable, httpStatus(t, err))
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM sessions WHERE user_id = ?`, uid))

	_, err = f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
	require.ErrorIs(t, err, domain.ErrRefreshInvalid)
	require.Zero(t, f.count(t, `SELECT count(*) FROM sessions WHERE user_id = ?`, uid))
}

func TestLogout_AFailedStatementIs503AndTheSessionStays(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	ctx := context.Background()
	uid := f.activeUser(t, "lo@example.com", "password123", domain.RoleStudent)
	tok, err := f.kit.Sessions.Login(ctx, "lo@example.com", "password123", "10.0.0.9")
	require.NoError(t, err)
	_, sid, err := auth.ParseAccessToken(f.kit.JWT, tok.AccessToken)
	require.NoError(t, err)
	for _, stmt := range []string{"rotated_at from sessions where id = $1 for update", "delete from sessions where id = $1"} {
		t.Run(stmt, func(t *testing.T) {
			faults.Fail(stmt)
			err := f.kit.Sessions.Logout(ctx, uid, sid)
			faults.Clear()
			require.Equal(t, http.StatusServiceUnavailable, httpStatus(t, err), "%v", err)
			require.Equal(t, 1, f.count(t, `SELECT count(*) FROM sessions WHERE id = ?`, sid))
		})
	}
}

// The middleware's Postgres fallback reports a failed read as an error (the
// request is then refused as unavailable), never as "no session".
func TestFallback_AFailedReadIsAnError(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	ctx := context.Background()
	uid := f.activeUser(t, "fe@example.com", "password123", domain.RoleStudent)
	tok, err := f.kit.Sessions.Login(ctx, "fe@example.com", "password123", "10.0.0.9")
	require.NoError(t, err)
	_, sid, err := auth.ParseAccessToken(f.kit.JWT, tok.AccessToken)
	require.NoError(t, err)
	for _, stmt := range []string{"rotated_at from sessions where id = $1", "where u.id ="} {
		t.Run(stmt, func(t *testing.T) {
			faults.Fail(stmt)
			_, ok, err := f.kit.Sessions.Fallback(ctx, uid, sid)
			faults.Clear()
			require.Error(t, err)
			require.False(t, ok)
		})
	}
	// The user row is gone (deleted by hand): no entry, no error.
	require.NoError(t, f.db.Exec(`DELETE FROM users WHERE id = ?`, uid).Error)
	_, ok, err := f.kit.Sessions.Fallback(ctx, uid, sid)
	require.NoError(t, err)
	require.False(t, ok)
}
