// Package session is login, refresh and logout (sequence doc, flow 2): direct
// transactions in identity, no workflow and no event.
//
// The authorization entries in the auth Redis are written only here (login and
// refresh, while the user row is locked: FOR UPDATE by login, FOR SHARE by
// refresh) and deleted before the database
// change they reflect, with the standby's confirmation. A failure in between
// leaves a missing entry (the client refreshes) and never a stale one.
package session

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	sessionrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/session"
	userrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/ratelimit"
)

// Login limits (system design, "Login protection"). Only failures count. The
// account+address budget refuses; the all-address budget never locks the owner
// out: past it, an address that has not signed in to this account before waits
// loginFriction before its password is even checked.
var (
	loginPerAccountIPLimit = ratelimit.PerMinute(5)
	loginPerAccountLimit   = ratelimit.PerMinute(20)
)

const (
	loginFriction = 2 * time.Second
	seenAddresses = 30 * 24 * time.Hour
)

// Tokens is what login and refresh return.
type Tokens struct {
	AccessToken      string
	AccessExpiresAt  time.Time
	RefreshToken     string
	RefreshExpiresAt time.Time
}

// Service runs the session flows.
type Service struct {
	users    *userrepo.Repository
	sessions *sessionrepo.Repository
	entries  *auth.Entries
	rdb      *redis.Client // auth Redis: limits and seen addresses
	limiter  *ratelimit.Limiter
	jwt      config.JWTConfig
	cfg      config.SessionConfig
	gate     *auth.ArgonGate
	dummy    string
	refresh  chan struct{} // REFRESH_CONCURRENCY slots
	now      func() time.Time
	sleep    func(context.Context, time.Duration)
}

// NewService returns the session service. gate is the login argon2 pool, apart
// from the pool that hashes new passwords, so a flood of resets cannot starve
// logins.
func NewService(db *gorm.DB, entries *auth.Entries, rdb *redis.Client, jwt config.JWTConfig, cfg config.SessionConfig, argon config.Argon2Config, gate *auth.ArgonGate) *Service {
	dummy, err := auth.NewDummyHash(argon)
	if err != nil {
		dummy = auth.DummyHash
	}
	n := cfg.RefreshConcurrency
	if n < 1 {
		n = 64
	}
	return &Service{
		users: userrepo.New(db), sessions: sessionrepo.New(db), entries: entries, rdb: rdb, limiter: ratelimit.New(rdb),
		jwt: jwt, cfg: cfg, gate: gate, dummy: dummy, refresh: make(chan struct{}, n), now: time.Now,
		sleep: func(ctx context.Context, d time.Duration) {
			select {
			case <-time.After(d):
			case <-ctx.Done():
			}
		},
	}
}

// Login checks the password and opens a session.
func (s *Service) Login(ctx context.Context, email, password, clientIP string) (Tokens, error) {
	acct := strings.ToLower(strings.TrimSpace(email))
	ipKey := ratelimit.AccountIPKey("login", acct, clientIP)
	acctKey := ratelimit.AccountKey("login", acct)
	if err := s.limiter.Check(ctx, ipKey, loginPerAccountIPLimit); err != nil {
		return Tokens{}, err
	}
	if s.limiter.Check(ctx, acctKey, loginPerAccountLimit) != nil && !s.seen(ctx, acct, clientIP) {
		s.sleep(ctx, loginFriction)
	}
	fail := func() (Tokens, error) {
		_ = s.limiter.Allow(ctx, ipKey, loginPerAccountIPLimit)
		_ = s.limiter.Allow(ctx, acctKey, loginPerAccountLimit)
		return Tokens{}, domain.ErrInvalidCredentials
	}

	u, err := s.users.ByEmail(ctx, acct, userrepo.NoLock)
	if errors.Is(err, userrepo.ErrNotFound) || (err == nil && u.PasswordHash == nil) {
		// Same work as a real check, so timing does not tell whether the account
		// exists.
		if _, err := s.gate.Verify(ctx, s.dummy, password); err != nil {
			return Tokens{}, argonErr(err)
		}
		return fail()
	}
	if err != nil {
		// Postgres unreachable: 503 and retry, as on every other identity route.
		return Tokens{}, apperrors.ErrUnavailable.Wrap(err)
	}
	ok, err := s.gate.Verify(ctx, *u.PasswordHash, password)
	if err != nil {
		return Tokens{}, argonErr(err)
	}
	// A pending, suspended or deleted account answers exactly like a wrong
	// password, so login is never an oracle.
	if !ok || u.Status != domain.StatusActive {
		return fail()
	}

	var sess domain.Session
	var refresh string
	err = s.users.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// FOR UPDATE, not FOR SHARE: a user's logins take turns, so each one
		// counts the sessions the others committed and the cap holds; and a
		// refresh (FOR SHARE on this row) of a session the cap ends waits,
		// then finds it gone, so it cannot write its entry back.
		locked, err := s.users.WithTx(tx).ByID(ctx, u.ID, userrepo.ForUpdate)
		if err != nil {
			return err
		}
		// Re-checked under the lock: a role change or reset may have committed
		// since the password was checked.
		if locked.Status != domain.StatusActive || locked.PasswordHash == nil || *locked.PasswordHash != *u.PasswordHash {
			return domain.ErrInvalidCredentials
		}
		// The session is made under the lock, so its created_at follows the
		// order the user's logins commit in: a login that waited for another
		// is the newer one, and the cap never ends the session it just made.
		now := s.now().UTC()
		sess = domain.Session{ID: uuid.Must(uuid.NewV7()), UserID: u.ID, CreatedAt: now, RotatedAt: now}
		var hash []byte
		refresh, hash, err = auth.NewRefreshToken(s.cfg.RefreshKey, sess.ID)
		if err != nil {
			return apperrors.ErrInternal.Wrap(err)
		}
		sess.CurrentHash = hash
		repo := s.sessions.WithTx(tx)
		if err := repo.Insert(ctx, sess); err != nil {
			return err
		}
		if err := s.enforceCap(ctx, repo, u.ID, sess.ID); err != nil {
			return err
		}
		return s.writeEntries(ctx, locked, sess)
	})
	if err != nil {
		return Tokens{}, s.txErr(err)
	}
	_ = s.rdb.SAdd(ctx, seenKey(acct), clientIP).Err()
	_ = s.rdb.Expire(ctx, seenKey(acct), seenAddresses).Err()
	return s.tokens(u.ID, sess, refresh)
}

// enforceCap ends the user's oldest sessions beyond SESSION_MAX_PER_USER,
// never keep (the session the caller just made). Call it while holding the
// user row FOR UPDATE.
func (s *Service) enforceCap(ctx context.Context, repo *sessionrepo.Repository, userID, keep uuid.UUID) error {
	ids, err := repo.IDsOfUser(ctx, userID)
	if err != nil {
		return err
	}
	extra := len(ids) - s.cfg.MaxPerUser
	if extra <= 0 {
		return nil
	}
	var old []uuid.UUID
	for _, id := range ids {
		if len(old) == extra {
			break
		}
		if id != keep {
			old = append(old, id)
		}
	}
	if err := s.entries.DeleteSessions(ctx, old...); err != nil {
		return err
	}
	return repo.DeleteIDs(ctx, old)
}

// Refresh rotates the session's refresh token. A forged token is ignored (401,
// nothing changes); a genuine token that is not the current one was reused, so
// the session ends (no grace period, even for an honest retry).
func (s *Service) Refresh(ctx context.Context, token string) (Tokens, error) {
	sid, hash, ok := auth.ParseRefreshToken(s.cfg.RefreshKey, token)
	if !ok {
		return Tokens{}, domain.ErrRefreshInvalid
	}
	select {
	case s.refresh <- struct{}{}:
		defer func() { <-s.refresh }()
	default:
		return Tokens{}, domain.ErrRefreshBusy
	}
	now := s.now().UTC()
	var out Tokens
	var reused, ended bool
	// Lock order everywhere: the user row, then the session row (a password
	// reset locks the user, then deletes the sessions). The session is read
	// unlocked first for its user, then locked and read again.
	peek, err := s.sessions.ByID(ctx, sid)
	if errors.Is(err, sessionrepo.ErrNotFound) {
		return Tokens{}, domain.ErrRefreshInvalid
	}
	if err != nil {
		return Tokens{}, s.txErr(err)
	}
	err = s.users.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.sessions.WithTx(tx)
		u, err := s.users.WithTx(tx).ByID(ctx, peek.UserID, userrepo.ForShare)
		if err != nil {
			return err
		}
		sess, err := repo.ByIDForUpdate(ctx, sid)
		if errors.Is(err, sessionrepo.ErrNotFound) || (err == nil && sess.UserID != u.ID) {
			return domain.ErrRefreshInvalid
		}
		if err != nil {
			return err
		}
		end := func() error {
			if err := s.entries.DeleteSessions(ctx, sid); err != nil {
				return err
			}
			return repo.Delete(ctx, sid)
		}
		switch {
		case !now.Before(sess.ExpiresAt(s.cfg.IdleTTL, s.cfg.MaxTTL)), u.Status != domain.StatusActive:
			ended = true
			return end() // committed, then answered 401
		case !equal(hash, sess.CurrentHash):
			reused, ended = true, true
			return end()
		}
		next, nextHash, err := auth.NewRefreshToken(s.cfg.RefreshKey, sid)
		if err != nil {
			return err
		}
		if err := repo.Rotate(ctx, sid, nextHash, now); err != nil {
			return err
		}
		sess.RotatedAt = now
		if err := s.writeEntries(ctx, u, sess); err != nil {
			return err
		}
		out, err = s.tokens(u.ID, sess, next)
		return err
	})
	if err == nil && ended {
		if reused {
			slog.WarnContext(ctx, "refresh token reused: session ended", slog.String("session_id", sid.String()))
		}
		return Tokens{}, domain.ErrRefreshInvalid
	}
	if err != nil {
		return Tokens{}, s.txErr(err)
	}
	return out, nil
}

// Logout ends the caller's session at once.
func (s *Service) Logout(ctx context.Context, userID, sessionID uuid.UUID) error {
	err := s.users.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.sessions.WithTx(tx)
		sess, err := repo.ByIDForUpdate(ctx, sessionID)
		if errors.Is(err, sessionrepo.ErrNotFound) || (err == nil && sess.UserID != userID) {
			return nil // already gone: logout is idempotent
		}
		if err != nil {
			return err
		}
		if err := s.entries.DeleteSessions(ctx, sessionID); err != nil {
			return err
		}
		return repo.Delete(ctx, sessionID)
	})
	return s.txErr(err)
}

// Fallback is identity-api's answer to a missing authorization entry: it reads
// its own Postgres (the session exists, belongs to the user and has not ended;
// the caller checks the user is active) and lets the request through without
// writing an entry; entries are written only by login and refresh, under the
// lock.
func (s *Service) Fallback(ctx context.Context, userID, sessionID uuid.UUID) (auth.UserEntry, bool, error) {
	sess, err := s.sessions.ByID(ctx, sessionID)
	if errors.Is(err, sessionrepo.ErrNotFound) {
		return auth.UserEntry{}, false, nil
	}
	if err != nil {
		return auth.UserEntry{}, false, err
	}
	if sess.UserID != userID || !s.now().Before(sess.ExpiresAt(s.cfg.IdleTTL, s.cfg.MaxTTL)) {
		return auth.UserEntry{}, false, nil
	}
	u, err := s.users.ByID(ctx, userID, userrepo.NoLock)
	if errors.Is(err, userrepo.ErrNotFound) {
		return auth.UserEntry{}, false, nil
	}
	if err != nil {
		return auth.UserEntry{}, false, err
	}
	return auth.UserEntry{Role: string(u.Role), Status: string(u.Status)}, true, nil
}

// PruneExpired deletes ended sessions (identity-worker's job).
func (s *Service) PruneExpired(ctx context.Context, limit int) (int64, error) {
	return s.sessions.PruneExpired(ctx, s.now().UTC(), s.cfg.IdleTTL, s.cfg.MaxTTL, limit)
}

func (s *Service) writeEntries(ctx context.Context, u domain.User, sess domain.Session) error {
	ttl := sess.ExpiresAt(s.cfg.IdleTTL, s.cfg.MaxTTL).Sub(s.now())
	return s.entries.Write(ctx, u.ID, auth.UserEntry{Role: string(u.Role), Status: string(u.Status)}, sess.ID, ttl)
}

func (s *Service) tokens(userID uuid.UUID, sess domain.Session, refresh string) (Tokens, error) {
	access, exp, err := auth.IssueAccessToken(s.jwt, userID, sess.ID, s.now())
	if err != nil {
		return Tokens{}, apperrors.ErrInternal.Wrap(err)
	}
	return Tokens{AccessToken: access, AccessExpiresAt: exp, RefreshToken: refresh, RefreshExpiresAt: sess.ExpiresAt(s.cfg.IdleTTL, s.cfg.MaxTTL)}, nil
}

func (s *Service) seen(ctx context.Context, acct, ip string) bool {
	ok, err := s.rdb.SIsMember(ctx, seenKey(acct), ip).Result()
	return err == nil && ok
}

func seenKey(acct string) string { return "login:seen:" + acct }

// txErr maps a transaction's error to the answer.
func (s *Service) txErr(err error) error {
	var ae *apperrors.AppError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &ae):
		return ae
	case errors.Is(err, auth.ErrNotConfirmed):
		slog.Error("auth Redis standby did not confirm a delete", slog.Bool("alert", true))
		return domain.ErrAuthStoreUnconfirmed
	}
	return apperrors.ErrUnavailable.Wrap(err)
}

func argonErr(err error) error {
	if errors.Is(err, auth.ErrArgonBusy) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return apperrors.ErrUnavailable.Wrap(err)
	}
	return apperrors.ErrInternal.Wrap(err)
}

func equal(a, b []byte) bool { return auth.ConstantTimeEqual(a, b) }

// WithLimiter sets the rate limiter (identity-api's: the queues-and-rate-limits
// Redis, with the in-process fallback for login).
func (s *Service) WithLimiter(l *ratelimit.Limiter) *Service {
	s.limiter = l
	return s
}
