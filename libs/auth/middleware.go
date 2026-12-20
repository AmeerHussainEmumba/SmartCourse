package auth

import (
	"context"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// ErrEntryMissing is the answer when the token is valid but an authorization
// entry is missing (expired, deleted by a role change or logout, or Redis was
// flushed): the client refreshes through identity, which writes the entries
// again, after the Retry-After the answer carries.
var ErrEntryMissing = apperrors.New(http.StatusUnauthorized, "auth_entry_missing", "Please refresh your session.")

// StatusActive is the only user status that is let through.
const StatusActive = "active"

// Fallback is what identity-api does when an entry is missing: it reads its own
// Postgres instead of sending the client to refresh. found false means the
// session or the user is gone (401).
type Fallback func(ctx context.Context, userID, sessionID uuid.UUID) (UserEntry, bool, error)

// Authenticator checks the access token and the authorization entries of every
// request.
type Authenticator struct {
	cfg      config.JWTConfig
	entries  *Entries
	fallback Fallback
	// lookupTimeout bounds the Redis call: past it the request is refused (503).
	lookupTimeout time.Duration
	// retryAfter picks the Retry-After of an auth_entry_missing answer.
	retryAfter func() int
}

// NewAuthenticator returns an Authenticator reading the entries from the auth
// Redis.
func NewAuthenticator(cfg config.JWTConfig, entries *Entries) *Authenticator {
	return &Authenticator{
		cfg: cfg, entries: entries, lookupTimeout: 500 * time.Millisecond,
		// 1 to 5 seconds at random, so clients whose entries vanished together
		// (a Redis flush) spread their refreshes out.
		retryAfter: func() int { return 1 + rand.IntN(5) },
	}
}

// WithFallback sets the Postgres read identity-api uses for a missing entry.
func (a *Authenticator) WithFallback(f Fallback) *Authenticator {
	a.fallback = f
	return a
}

// Require is the middleware of every route that needs a signed-in user: a valid
// access token, both entries present, the session belonging to the user and the
// user active. It puts the Identity in the request context.
func (a *Authenticator) Require() gin.HandlerFunc {
	return func(c *gin.Context) {
		const prefix = "Bearer "
		header := c.GetHeader("Authorization")
		if !strings.HasPrefix(header, prefix) {
			httpx.Fail(c, apperrors.ErrUnauthorized)
			return
		}
		userID, sessionID, err := ParseAccessToken(a.cfg, strings.TrimPrefix(header, prefix))
		if err != nil {
			httpx.Fail(c, apperrors.ErrUnauthorized)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), a.lookupTimeout)
		found, err := a.entries.Read(ctx, userID, sessionID)
		cancel()
		if err != nil {
			// Redis is down: nothing runs, rather than running unchecked.
			httpx.Fail(c, apperrors.ErrUnavailable.Wrap(err))
			return
		}
		user := found.User
		if !found.Found {
			if a.fallback == nil {
				c.Header("Retry-After", strconv.Itoa(a.retryAfter()))
				httpx.Fail(c, ErrEntryMissing)
				return
			}
			u, ok, ferr := a.fallback(c.Request.Context(), userID, sessionID)
			if ferr != nil {
				httpx.Fail(c, apperrors.ErrUnavailable.Wrap(ferr))
				return
			}
			if !ok {
				httpx.Fail(c, apperrors.ErrUnauthorized)
				return
			}
			user = u
		}
		if user.Status != StatusActive {
			httpx.Fail(c, apperrors.ErrUnauthorized)
			return
		}
		id := Identity{UserID: userID, SessionID: sessionID, Role: user.Role}
		c.Request = c.Request.WithContext(WithIdentity(c.Request.Context(), id))
		c.Next()
	}
}

// Optional is Require for a public route that shows more to a signed-in caller
// (the course outline's lesson content): with no Authorization header the
// request goes on as a visitor, with no Redis lookup; with one, the token and
// entries are checked exactly as Require does, and a bad token is refused
// rather than silently treated as a visitor.
func (a *Authenticator) Optional() gin.HandlerFunc {
	require := a.Require()
	return func(c *gin.Context) {
		if c.GetHeader("Authorization") == "" {
			c.Next()
			return
		}
		require(c)
	}
}

// RequireRole refuses (403) a signed-in user whose role is not one of roles. It
// runs after Require.
func RequireRole(roles ...string) gin.HandlerFunc {
	allowed := make(map[string]bool, len(roles))
	for _, r := range roles {
		allowed[r] = true
	}
	return func(c *gin.Context) {
		id, ok := FromContext(c.Request.Context())
		if !ok {
			httpx.Fail(c, apperrors.ErrUnauthorized)
			return
		}
		if !allowed[id.Role] {
			httpx.Fail(c, apperrors.ErrForbidden)
			return
		}
		c.Next()
	}
}
