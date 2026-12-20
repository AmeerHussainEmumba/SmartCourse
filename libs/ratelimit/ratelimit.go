// Package ratelimit wires ADR-0020's GCRA design in: one atomic Redis call
// per check via go-redis/redis_rate, replacing the naive INCR+EXPIRE
// fixed-window approach that allows roughly double the intended rate for
// traffic straddling a window boundary — the flaw that made this a
// dedicated ADR rather than three lines of Redis code.
//
// This is exactly the "Shared Resource Synchronization... rate limiter
// state" case SmartCourse.md names explicitly, and it's the one that must
// NOT be a sync.Mutex/RWMutex: rate-limit state is shared across every API
// replica, not one process, so it lives in Redis (RFC §10.3's specific
// warning about the most common concurrency mistake in a horizontally
// scaled Go service).
package ratelimit

import (
	"context"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	goredisrate "github.com/go-redis/redis_rate/v10"
	"github.com/redis/go-redis/v9"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

const (
	breakFor = time.Second      // Redis is skipped this long after a failure
	logEvery = 10 * time.Second // at most one warning this often
)

// down reports whether a recent failure says to skip Redis.
func (l *Limiter) down() bool { return time.Now().UnixNano() < l.downUntil.Load() }

// Timeout bounds one Redis call: past it the check fails open (or falls back
// to the in-process limit), so a slow Redis never slows a login.
const Timeout = 150 * time.Millisecond

type Limiter struct {
	// downUntil (unix nanos): after a failed call Redis is not tried again
	// for breakFor, so an outage costs one timeout a second, not one per
	// check. lastLog samples the warning the same way.
	downUntil atomic.Int64
	lastLog   atomic.Int64
	rl        *goredisrate.Limiter
	// local, when set, limits in this process while Redis is unavailable
	// (WithLocalFallback); nil fails open.
	local *local
}

// New is a limiter over rdb (the queues-and-rate-limits Redis).
//
// Timeout is a context deadline, and go-redis honours a context deadline on
// the connection only with ContextTimeoutEnabled; without it a hung Redis
// holds the call for the client's own read timeout (seconds), not Timeout.
// A client without it is therefore copied, with it on (its own pool, same
// address and credentials), so the bound holds whatever client is passed. A nil client is kept
// (callers that never limit, such as tests, pass none).
func New(rdb *redis.Client) *Limiter {
	if rdb != nil && !rdb.Options().ContextTimeoutEnabled {
		opt := *rdb.Options()
		opt.ContextTimeoutEnabled = true
		rdb = redis.NewClient(&opt)
	}
	return &Limiter{rl: goredisrate.NewLimiter(rdb)}
}

// WithLocalFallback makes l limit in this process while Redis is unavailable,
// with the same limits per key (each replica then admits the limit on its
// own): for the login routes, where failing fully open would leave password
// guessing unlimited during a Redis outage.
func (l *Limiter) WithLocalFallback() *Limiter {
	l.local = newLocal()
	return l
}

// redisDown records a failed Redis call: a counter and a log line, then the
// in-process limit if there is one.
func (l *Limiter) redisDown(ctx context.Context, key string, limit goredisrate.Limit, cost int, err error) (time.Duration, error) {
	FailOpen.Inc()
	now := time.Now()
	if err != nil {
		l.downUntil.Store(now.Add(breakFor).UnixNano())
	}
	if last := l.lastLog.Load(); now.UnixNano()-last > int64(logEvery) && l.lastLog.CompareAndSwap(last, now.UnixNano()) {
		slog.WarnContext(ctx, "rate limiter: Redis unavailable (sampled; ratelimit_redis_unavailable_total counts every check)",
			slog.Bool("fallback", l.local != nil), slog.Any("error", err))
	}
	if l.local == nil {
		return 0, nil
	}
	return l.local.allow(key, limit, cost, time.Now())
}

// Allow checks key against limit, consuming one unit on every call
// regardless of outcome (GCRA semantics — a rejected call still counts,
// which is what makes it resistant to retry storms). Exposed directly
// (not only via Middleware) so service-layer code can apply a per-identity
// limit that isn't knowable until the request body is parsed — e.g.
// per-account login attempts, where the account is the email in the body,
// not something route-level middleware can see.
func (l *Limiter) Allow(ctx context.Context, key string, limit goredisrate.Limit) error {
	_, err := l.allow(ctx, key, limit)
	return err
}

// allow is Allow that also reports how long until the next call would be
// admitted (zero when this one was).
func (l *Limiter) allow(ctx context.Context, key string, limit goredisrate.Limit) (time.Duration, error) {
	if l.down() {
		return l.redisDown(ctx, key, limit, 1, nil)
	}
	cctx, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	res, err := l.rl.Allow(cctx, key, limit)
	if err != nil && ctx.Err() != nil {
		return 0, ctx.Err() // the caller gave up: not a Redis failure
	}
	if err != nil {
		// Fails open (RFC §13.4: "Redis down... Rate limiting fails open,
		// logged"), or to the in-process limit: a Redis outage degrades to
		// "less rate limiting", never to "nobody can authenticate".
		return l.redisDown(ctx, key, limit, 1, err)
	}
	if res.Allowed == 0 {
		return res.RetryAfter, apperrors.ErrRateLimited
	}
	return 0, nil
}

// Check reports whether key still has budget under limit WITHOUT consuming
// any (GCRA with cost 0). It returns ErrRateLimited once the burst is
// exhausted. Use it with Allow to build "count failures only" limits:
// Check before the guarded operation, Allow (consume) only when it fails.
// Like Allow it fails open if Redis is unavailable.
func (l *Limiter) Check(ctx context.Context, key string, limit goredisrate.Limit) error {
	if l.down() {
		_, err := l.redisDown(ctx, key, limit, 0, nil)
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	res, err := l.rl.AllowN(cctx, key, limit, 0)
	if err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		_, err := l.redisDown(ctx, key, limit, 0, err)
		return err
	}
	if res.Remaining < 1 {
		return apperrors.ErrRateLimited
	}
	return nil
}

// Middleware applies a per-client-IP limit to every request in the group
// it's attached to. keyPrefix scopes the limiter — RFC §5.7's
// ratelimit:{scope}:{identity} keyspace — so /auth/login and
// /auth/register don't share a budget.
func (l *Limiter) Middleware(keyPrefix string, limit goredisrate.Limit) gin.HandlerFunc {
	return func(c *gin.Context) {
		key := "ratelimit:" + keyPrefix + ":ip:" + c.ClientIP()
		if wait, err := l.allow(c.Request.Context(), key, limit); err != nil {
			// RFC 9110 §10.2.3: tell the client when to come back, in whole seconds, at least 1.
			secs := int((wait + time.Second - 1) / time.Second)
			c.Header("Retry-After", strconv.Itoa(max(secs, 1)))
			httpx.Fail(c, err)
			return
		}
		c.Next()
	}
}

// MiddlewareBy is Middleware keyed by who(c) instead of the client address: a
// per-user limit on an authenticated route (who reads the signed-in user).
// An empty identity falls back to the client address.
func (l *Limiter) MiddlewareBy(keyPrefix string, limit goredisrate.Limit, who func(*gin.Context) string) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := who(c)
		key := "ratelimit:" + keyPrefix + ":user:" + id
		if id == "" {
			key = "ratelimit:" + keyPrefix + ":ip:" + c.ClientIP()
		}
		if wait, err := l.allow(c.Request.Context(), key, limit); err != nil {
			secs := int((wait + time.Second - 1) / time.Second)
			c.Header("Retry-After", strconv.Itoa(max(secs, 1)))
			httpx.Fail(c, err)
			return
		}
		c.Next()
	}
}

// AccountKey builds the Redis key for a per-account limit (RFC §11.3:
// "Rate limiting per IP and per account") — exported so callers stay
// consistent with Middleware's key format without duplicating the prefix
// convention.
func AccountKey(scope, identity string) string {
	return "ratelimit:" + scope + ":acct:" + identity
}

// AccountIPKey builds the key for a limit scoped to one account as seen from
// one client IP, so traffic from other IPs cannot exhaust it.
func AccountIPKey(scope, identity, ip string) string {
	return "ratelimit:" + scope + ":acctip:" + identity + ":" + ip
}

// Re-exported constructors so callers don't need a second import just to
// build a Limit value.
var (
	PerMinute = goredisrate.PerMinute
	PerHour   = goredisrate.PerHour
)
