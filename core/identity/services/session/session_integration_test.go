//go:build integration

package session_test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	sessionsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/session"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/identitytest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

type fixture struct {
	env *testenv.Env
	db  *gorm.DB
	rdb *redis.Client
	kit *identitytest.Kit
}

func setup(t *testing.T) fixture {
	t.Helper()
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	return fixture{env: env, db: db, rdb: env.RDB, kit: identitytest.New(t, db, env.RDB)}
}

// activeUser creates an active user with password and role.
func (f fixture) activeUser(t *testing.T, email, password string, role domain.Role) uuid.UUID {
	t.Helper()
	hash, err := auth.HashPassword(identitytest.Argon(), password)
	require.NoError(t, err)
	id := uuid.Must(uuid.NewV7())
	roleID, _ := role.ID()
	require.NoError(t, f.db.Exec(`INSERT INTO users (id, email, password_hash, full_name, status) VALUES (?, ?, ?, 'U', 'active')`, id, email, hash).Error)
	require.NoError(t, f.db.Exec(`INSERT INTO user_roles (user_id, role_id) VALUES (?, ?)`, id, roleID).Error)
	return id
}

func (f fixture) count(t *testing.T, q string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.Raw(q, args...).Row().Scan(&n))
	return n
}

func TestLogin_WritesEntriesAndIssuesTokens(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	uid := f.activeUser(t, "a@example.com", "password123", domain.RoleInstructor)
	tok, err := f.kit.Sessions.Login(ctx, "A@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)
	gotUser, sid, err := auth.ParseAccessToken(f.kit.JWT, tok.AccessToken)
	require.NoError(t, err)
	require.Equal(t, uid, gotUser)
	look, err := f.kit.Entries.Read(ctx, uid, sid)
	require.NoError(t, err)
	require.True(t, look.Found)
	require.Equal(t, auth.UserEntry{Role: "instructor", Status: "active"}, look.User)
	require.WithinDuration(t, time.Now().Add(7*24*time.Hour), tok.RefreshExpiresAt, time.Minute)
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM sessions`))
}

// Wrong password, unknown email, pending, suspended and deleted accounts all
// answer the same invalid_credentials.
func TestLogin_EveryRefusalLooksTheSame(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.activeUser(t, "ok@example.com", "password123", domain.RoleStudent)
	for _, st := range []string{"suspended", "deleted"} {
		id := f.activeUser(t, st+"@example.com", "password123", domain.RoleStudent)
		require.NoError(t, f.db.Exec(`UPDATE users SET status = ? WHERE id = ?`, st, id).Error)
	}
	require.NoError(t, f.db.Exec(`INSERT INTO users (id, email, status) VALUES (?, 'pending@example.com', 'pending')`, uuid.New()).Error)
	for email, pw := range map[string]string{
		"ok@example.com": "wrong-password", "nobody@example.com": "password123", "pending@example.com": "password123",
		"suspended@example.com": "password123", "deleted@example.com": "password123",
	} {
		_, err := f.kit.Sessions.Login(ctx, email, pw, "10.0.0.9")
		require.ErrorIs(t, err, domain.ErrInvalidCredentials, email)
	}
}

func TestLogin_PerAccountAndAddressLimitRefuses(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.activeUser(t, "lim@example.com", "password123", domain.RoleStudent)
	for range 5 {
		_, _ = f.kit.Sessions.Login(ctx, "lim@example.com", "wrong", "10.0.0.2")
	}
	_, err := f.kit.Sessions.Login(ctx, "lim@example.com", "password123", "10.0.0.2")
	require.Error(t, err)
	require.NotErrorIs(t, err, domain.ErrInvalidCredentials, "the sixth try is refused by the limit, not checked")
	// Another address is not locked out by the first one's failures.
	_, err = f.kit.Sessions.Login(ctx, "lim@example.com", "password123", "10.0.0.3")
	require.NoError(t, err)
}

func TestLogin_CapEndsTheOldestSession(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	uid := f.activeUser(t, "cap@example.com", "password123", domain.RoleStudent)
	first, err := f.kit.Sessions.Login(ctx, "cap@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)
	_, firstSID, _ := auth.ParseAccessToken(f.kit.JWT, first.AccessToken)
	for range 3 { // cap is 3 in the tests
		_, err := f.kit.Sessions.Login(ctx, "cap@example.com", "password123", "10.0.0.1")
		require.NoError(t, err)
	}
	require.Equal(t, 3, f.count(t, `SELECT count(*) FROM sessions WHERE user_id = ?`, uid))
	look, _ := f.kit.Entries.Read(ctx, uid, firstSID)
	require.False(t, look.Found, "the oldest session's entry is gone")
	_, err = f.kit.Sessions.Refresh(ctx, first.RefreshToken)
	require.ErrorIs(t, err, domain.ErrRefreshInvalid)
}

// Logins of one user at the same time never leave more sessions than the cap,
// in Postgres or in Redis: each login holds the user row FOR UPDATE, so they
// insert and count one at a time.
func TestLogin_ConcurrentLoginsKeepTheCap(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	uid := f.activeUser(t, "many@example.com", "password123", domain.RoleStudent)
	const n = 12
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, n)
	sids := make([]uuid.UUID, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			// The password check has few slots; under the race detector a
			// login can find them busy (503, retry later), as a client would.
			var tok sessionsvc.Tokens
			var err error
			for range 20 {
				tok, err = f.kit.Sessions.Login(ctx, "many@example.com", "password123", "10.0.0.1")
				if ae, ok := apperrors.As(err); !ok || ae.HTTPStatus != http.StatusServiceUnavailable {
					break
				}
			}
			if errs[i] = err; err == nil {
				_, sids[i], _ = auth.ParseAccessToken(f.kit.JWT, tok.AccessToken)
			}
		}()
	}
	close(start)
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, 3, f.count(t, `SELECT count(*) FROM sessions WHERE user_id = ?`, uid), "cap is 3 in the tests")
	live := 0
	for _, sid := range sids {
		if look, err := f.kit.Entries.Read(ctx, uid, sid); err == nil && look.Found {
			live++
		}
	}
	require.Equal(t, 3, live, "only the sessions kept have an entry")
}

// Postgres down: login answers 503 temporarily_unavailable (retry), as every
// other identity route does, not 500.
func TestLogin_PostgresDownIs503(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.activeUser(t, "down@example.com", "password123", domain.RoleStudent)
	down := f.env.ServiceDB(t, "identity")
	sqlDB, err := down.DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB.Close())
	argon := identitytest.Argon()
	svc := sessionsvc.NewService(down, f.kit.Entries, f.rdb, f.kit.JWT, f.kit.Session, argon, auth.NewArgonGate(argon))
	_, err = svc.Login(ctx, "down@example.com", "password123", "10.0.0.1")
	ae, ok := apperrors.As(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, apperrors.ErrUnavailable.Code, ae.Code)
}

// Rotation: the new token works, the old one (genuine but not current) ends
// the session; a forged token changes nothing.
func TestRefresh_RotatesAndAReusedTokenEndsTheSession(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.activeUser(t, "r@example.com", "password123", domain.RoleStudent)
	t1, err := f.kit.Sessions.Login(ctx, "r@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)

	_, err = f.kit.Sessions.Refresh(ctx, "forged.token")
	require.ErrorIs(t, err, domain.ErrRefreshInvalid)
	other, _, _ := auth.NewRefreshToken([]byte("ffffffffffffffffffffffffffffffff"), uuid.New())
	_, err = f.kit.Sessions.Refresh(ctx, other)
	require.ErrorIs(t, err, domain.ErrRefreshInvalid)
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM sessions`), "a forged token ends nothing")

	t2, err := f.kit.Sessions.Refresh(ctx, t1.RefreshToken)
	require.NoError(t, err)
	require.NotEqual(t, t1.RefreshToken, t2.RefreshToken)

	_, err = f.kit.Sessions.Refresh(ctx, t1.RefreshToken)
	require.ErrorIs(t, err, domain.ErrRefreshInvalid, "a reused token is refused")
	require.Equal(t, 0, f.count(t, `SELECT count(*) FROM sessions`), "and the session is ended")
	_, err = f.kit.Sessions.Refresh(ctx, t2.RefreshToken)
	require.ErrorIs(t, err, domain.ErrRefreshInvalid, "the thief's newer token dies with it")
}

// A session ended by the cap is TestLogin_CapEndsTheOldestSession.
func TestRefresh_EndedByIdleTimeOrASuspension(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	uid := f.activeUser(t, "e@example.com", "password123", domain.RoleStudent)
	for name, sql := range map[string]string{
		"idle 7 days":   `UPDATE sessions SET rotated_at = now() - interval '8 days'`,
		"older than 30": `UPDATE sessions SET created_at = now() - interval '31 days'`,
		"suspended":     `UPDATE users SET status = 'suspended'`,
	} {
		require.NoError(t, f.db.Exec(`UPDATE users SET status = 'active' WHERE id = ?`, uid).Error)
		tok, err := f.kit.Sessions.Login(ctx, "e@example.com", "password123", "10.0.0.1")
		require.NoError(t, err, name)
		require.NoError(t, f.db.Exec(sql).Error)
		_, err = f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
		require.ErrorIs(t, err, domain.ErrRefreshInvalid, name)
		require.Equal(t, 0, f.count(t, `SELECT count(*) FROM sessions`), name)
	}
}

// A Redis flush: the entries are gone, a refresh writes them again, no new
// login needed.
func TestRefresh_RebuildsEntriesAfterAFlush(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	uid := f.activeUser(t, "flush@example.com", "password123", domain.RoleAdmin)
	tok, err := f.kit.Sessions.Login(ctx, "flush@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)
	require.NoError(t, f.rdb.FlushAll(ctx).Err())
	t2, err := f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
	require.NoError(t, err)
	_, sid, _ := auth.ParseAccessToken(f.kit.JWT, t2.AccessToken)
	look, err := f.kit.Entries.Read(ctx, uid, sid)
	require.NoError(t, err)
	require.True(t, look.Found)
	require.Equal(t, "admin", look.User.Role)
}

func TestLogout_EndsTheSessionAndIsIdempotent(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	uid := f.activeUser(t, "out@example.com", "password123", domain.RoleStudent)
	tok, err := f.kit.Sessions.Login(ctx, "out@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)
	_, sid, _ := auth.ParseAccessToken(f.kit.JWT, tok.AccessToken)
	require.NoError(t, f.kit.Sessions.Logout(ctx, uid, sid))
	look, _ := f.kit.Entries.Read(ctx, uid, sid)
	require.False(t, look.Found)
	require.Equal(t, 0, f.count(t, `SELECT count(*) FROM sessions`))
	require.NoError(t, f.kit.Sessions.Logout(ctx, uid, sid))
	_, err = f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
	require.ErrorIs(t, err, domain.ErrRefreshInvalid)
}

func TestFallback_ReadsPostgres(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	uid := f.activeUser(t, "fb@example.com", "password123", domain.RoleInstructor)
	tok, err := f.kit.Sessions.Login(ctx, "fb@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)
	_, sid, _ := auth.ParseAccessToken(f.kit.JWT, tok.AccessToken)
	u, ok, err := f.kit.Sessions.Fallback(ctx, uid, sid)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, auth.UserEntry{Role: "instructor", Status: "active"}, u)
	_, ok, err = f.kit.Sessions.Fallback(ctx, uuid.New(), sid)
	require.NoError(t, err)
	require.False(t, ok, "a session of another user")
}

func TestPruneExpired(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.activeUser(t, "p@example.com", "password123", domain.RoleStudent)
	_, err := f.kit.Sessions.Login(ctx, "p@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)
	_, err = f.kit.Sessions.Login(ctx, "p@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)
	require.NoError(t, f.db.Exec(`UPDATE sessions SET rotated_at = now() - interval '8 days' WHERE id = (SELECT id FROM sessions LIMIT 1)`).Error)
	n, err := f.kit.Sessions.PruneExpired(ctx, 100)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

// A refresh that waits behind a role change must write the NEW role: the lock
// is a statement of its own and the user is read after it (a single locking
// SELECT over the join would return the role from its old snapshot).
func TestRefresh_BlockedBehindARoleChangeWritesTheNewRole(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	uid := f.activeUser(t, "race@example.com", "password123", domain.RoleAdmin)
	tok, err := f.kit.Sessions.Login(ctx, "race@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)

	// A role change in flight: the user row is locked and the role changed.
	tx := f.db.Begin()
	require.NoError(t, tx.Exec(`SELECT 1 FROM users WHERE id = ? FOR UPDATE`, uid).Error)
	require.NoError(t, tx.Exec(`UPDATE user_roles SET role_id = 1 WHERE user_id = ?`, uid).Error)

	done := make(chan error, 1)
	var next string
	go func() {
		t2, err := f.kit.Sessions.Refresh(ctx, tok.RefreshToken)
		next = t2.AccessToken
		done <- err
	}()
	time.Sleep(300 * time.Millisecond) // the refresh is now waiting on the lock
	require.NoError(t, tx.Commit().Error)
	require.NoError(t, <-done)
	_, sid, err := auth.ParseAccessToken(f.kit.JWT, next)
	require.NoError(t, err)
	look, err := f.kit.Entries.Read(ctx, uid, sid)
	require.NoError(t, err)
	require.True(t, look.Found)
	require.Equal(t, "student", look.User.Role, "the refresh wrote the role it waited for, not the old one")
}

// Refresh and password reset take the user row, then the session: run
// together they never deadlock.
func TestRefreshAndReset_DoNotDeadlock(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.activeUser(t, "dl@example.com", "password123", domain.RoleStudent)
	for i := range 5 {
		tok, err := f.kit.Sessions.Login(ctx, "dl@example.com", "password123", "10.0.0.1")
		require.NoError(t, err)
		require.NoError(t, f.kit.Accounts.RequestReset(ctx, "dl@example.com"))
		// The test cannot read the mailed token, so it writes a known one.
		known, hash, _ := auth.GenerateOpaqueToken()
		require.NoError(t, f.db.Exec(`UPDATE password_reset_tokens SET token_hash = ?`, hash).Error)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Add(2)
		go func() { defer wg.Done(); _, errs[0] = f.kit.Sessions.Refresh(ctx, tok.RefreshToken) }()
		go func() {
			defer wg.Done()
			errs[1] = f.kit.Accounts.ConfirmReset(ctx, known, fmt.Sprintf("new-password-%d", i))
		}()
		wg.Wait()
		require.NoError(t, errs[1], "round %d: the reset must succeed", i)
		if errs[0] != nil {
			require.ErrorIs(t, errs[0], domain.ErrRefreshInvalid, "round %d: a refresh that loses ends cleanly", i)
		}
		// Back to the old password for the next round's login.
		hashPw, _ := auth.HashPassword(identitytest.Argon(), "password123")
		require.NoError(t, f.db.Exec(`UPDATE users SET password_hash = ?`, hashPw).Error)
	}
}

// The fallback refuses a session past its 30-day limit that was not pruned yet.
func TestFallback_RefusesAnEndedSession(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	uid := f.activeUser(t, "old@example.com", "password123", domain.RoleStudent)
	tok, err := f.kit.Sessions.Login(ctx, "old@example.com", "password123", "10.0.0.1")
	require.NoError(t, err)
	_, sid, _ := auth.ParseAccessToken(f.kit.JWT, tok.AccessToken)
	require.NoError(t, f.db.Exec(`UPDATE sessions SET created_at = now() - interval '31 days'`).Error)
	_, ok, err := f.kit.Sessions.Fallback(ctx, uid, sid)
	require.NoError(t, err)
	require.False(t, ok)
}
