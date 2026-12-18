package ratelimit

import (
	"context"
	"errors"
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

// A slow Redis is cut at Timeout.
func TestTimeoutBoundsTheCall(t *testing.T) {
	c := redis.NewClient(&redis.Options{Addr: "10.255.255.1:6379", MaxRetries: -1, DialTimeout: 5 * time.Second})
	t.Cleanup(func() { _ = c.Close() })
	start := time.Now()
	_ = New(c).Allow(context.Background(), "k", perMinute3)
	if d := time.Since(start); d > Timeout+500*time.Millisecond {
		t.Fatalf("call took %v, want about %v", d, Timeout)
	}
}
