package ratelimit

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredisrate "github.com/go-redis/redis_rate/v10"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// A Redis nobody listens on: every call fails fast.
func deadRedis(t *testing.T) *redis.Client {
	c := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 50 * time.Millisecond})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

var perMinute3 = goredisrate.Limit{Rate: 3, Burst: 3, Period: time.Minute}

// Without a fallback a Redis outage fails open, counted.
func TestRedisDown_FailsOpenAndCounts(t *testing.T) {
	l := New(deadRedis(t))
	before := testutil.ToFloat64(FailOpen)
	for range 10 {
		if err := l.Allow(context.Background(), "k", perMinute3); err != nil {
			t.Fatalf("fail open expected, got %v", err)
		}
	}
	if err := l.Check(context.Background(), "k", perMinute3); err != nil {
		t.Fatalf("check fails open, got %v", err)
	}
	if got := testutil.ToFloat64(FailOpen) - before; got != 11 {
		t.Fatalf("FailOpen += %v, want 11", got)
	}
}

// With the fallback the same limit holds in process.
func TestRedisDown_LocalFallbackLimits(t *testing.T) {
	l := New(deadRedis(t)).WithLocalFallback()
	for i := range 3 {
		if err := l.Allow(context.Background(), "login", perMinute3); err != nil {
			t.Fatalf("call %d limited too early: %v", i, err)
		}
	}
	if err := l.Check(context.Background(), "login", perMinute3); !errors.Is(err, apperrors.ErrRateLimited) {
		t.Fatalf("check after the burst = %v, want rate limited", err)
	}
	if err := l.Allow(context.Background(), "login", perMinute3); !errors.Is(err, apperrors.ErrRateLimited) {
		t.Fatalf("4th call = %v, want rate limited", err)
	}
	if err := l.Allow(context.Background(), "other", perMinute3); err != nil {
		t.Fatalf("keys are separate: %v", err)
	}
}

// The in-process budget refills with time.
func TestLocal_Refills(t *testing.T) {
	lc := newLocal()
	now := time.Now()
	for range 3 {
		if _, err := lc.allow("k", perMinute3, 1, now); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := lc.allow("k", perMinute3, 1, now); err == nil {
		t.Fatal("burst exceeded but allowed")
	}
	if _, err := lc.allow("k", perMinute3, 1, now.Add(20*time.Second)); err != nil {
		t.Fatalf("one unit refilled after 20 s: %v", err)
	}
}

// fakeRedis listens on loopback and counts the connections it accepts. A
// silent one never answers (a hung Redis); otherwise each connection is
// closed at once (a broken one). Nothing leaves the machine.
func fakeRedis(t *testing.T, silent bool) (*redis.Client, *atomic.Int64) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int64
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			if !silent {
				_ = c.Close()
				continue
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	c := redis.NewClient(&redis.Options{Addr: ln.Addr().String(), MaxRetries: -1, DialTimeout: 5 * time.Second})
	t.Cleanup(func() {
		_ = c.Close()
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	return c, &accepted
}

// A Redis that accepts and never answers is cut at Timeout, and the call
// fails open, counted.
func TestTimeoutBoundsTheCall(t *testing.T) {
	c, accepted := fakeRedis(t, true)
	before := testutil.ToFloat64(FailOpen)
	start := time.Now()
	if err := New(c).Allow(context.Background(), "k", perMinute3); err != nil {
		t.Fatalf("fail open expected, got %v", err)
	}
	d := time.Since(start)
	if accepted.Load() == 0 {
		t.Fatal("the call never reached the fake Redis")
	}
	if d < Timeout || d > Timeout+500*time.Millisecond {
		t.Fatalf("call took %v, want about %v", d, Timeout)
	}
	if got := testutil.ToFloat64(FailOpen) - before; got != 1 {
		t.Fatalf("FailOpen += %v, want 1", got)
	}
}

// After a failure Redis is skipped for breakFor (no connection attempts),
// then tried again.
func TestBreakerSkipsRedisThenRecovers(t *testing.T) {
	c, accepted := fakeRedis(t, false)
	l := New(c)
	_ = l.Allow(context.Background(), "k", perMinute3)
	first := accepted.Load()
	if first == 0 {
		t.Fatal("the first call never reached the fake Redis")
	}
	if !l.down() {
		t.Fatal("a failed call must open the breaker")
	}
	for range 5 {
		_ = l.Allow(context.Background(), "k", perMinute3)
		_ = l.Check(context.Background(), "k", perMinute3)
	}
	if got := accepted.Load(); got != first {
		t.Fatalf("Redis tried %d more times while the breaker was open", got-first)
	}
	time.Sleep(breakFor + 50*time.Millisecond)
	if l.down() {
		t.Fatal("the breaker must close after breakFor")
	}
	_ = l.Allow(context.Background(), "k", perMinute3)
	if accepted.Load() == first {
		t.Fatal("Redis not tried again after breakFor")
	}
}

// A caller that gives up gets its own context error: not counted as a Redis
// failure, not opening the breaker, and nothing consumed in process.
func TestCallerContextErrorIsNotARedisFailure(t *testing.T) {
	c, _ := fakeRedis(t, true)
	l := New(c).WithLocalFallback()
	before := testutil.ToFloat64(FailOpen)
	for range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		if err := l.Allow(ctx, "k", perMinute3); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Allow = %v, want the caller's deadline", err)
		}
		if err := l.Check(ctx, "k", perMinute3); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Check = %v, want the caller's deadline", err)
		}
		cancel()
	}
	if got := testutil.ToFloat64(FailOpen) - before; got != 0 {
		t.Fatalf("FailOpen += %v, want 0", got)
	}
	if l.down() {
		t.Fatal("a caller's give-up opened the breaker")
	}
	if len(l.local.tats) != 0 {
		t.Fatalf("in-process budget consumed: %v", l.local.tats)
	}
}

// A flood of new keys into a full table evicts the least-limited keys; a key
// deep in its limit stays limited (it is not reset by the flood).
func TestLocal_KeyFloodKeepsALimitedKey(t *testing.T) {
	lc := newLocal()
	lc.max = 100
	now := time.Now()
	for range 3 {
		if _, err := lc.allow("victim", perMinute3, 1, now); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 1000 {
		if _, err := lc.allow("flood-"+strconv.Itoa(i), perMinute3, 1, now); err != nil {
			t.Fatal(err)
		}
		if len(lc.tats) > lc.max {
			t.Fatalf("table grew to %d keys, bound %d", len(lc.tats), lc.max)
		}
	}
	if _, err := lc.allow("victim", perMinute3, 1, now); !errors.Is(err, apperrors.ErrRateLimited) {
		t.Fatalf("victim after the flood = %v, want still rate limited", err)
	}
}

// New accepts a nil client (callers that never limit, such as unit tests of a
// service that only builds its limiter): the copy for ContextTimeoutEnabled
// is skipped instead of dereferencing it.
func TestNew_NilClient(t *testing.T) {
	if New(nil) == nil {
		t.Fatal("New(nil) returned nil")
	}
}
