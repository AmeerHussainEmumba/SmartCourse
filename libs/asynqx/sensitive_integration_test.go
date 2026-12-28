//go:build integration

// HandleSensitive: a task whose payload must not outlive it (a secret link)
// never lands in Asynq's archive, even when its last attempt panics or runs
// past its timeout. Earlier attempts still retry. Subtests of TestAsynqx.
package asynqx_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
)

// sensitiveRun runs one sensitive task with one retry (two attempts) through
// handler and waits for it to leave Redis. It returns the attempts made and
// the error OnExhausted received.
func sensitiveRun(t *testing.T, redis asynqx.RedisOpt, id string, timeout time.Duration, handler asynqx.HandlerFunc) (int32, error) {
	t.Helper()
	c := newClient(t, redis)
	insp := newInspector(t, redis)
	var hook, attempts atomic.Int32
	var gotErr atomic.Value
	srv := newServer(t, asynqx.ServerConfig{
		Redis:   redis,
		Backoff: asynqx.BackoffConfig{Base: 100 * time.Millisecond, Max: 100 * time.Millisecond},
		OnExhausted: func(_ context.Context, f asynqx.FailedTask) {
			gotErr.Store(f.Err)
			hook.Add(1)
		},
	})
	srv.HandleSensitive(taskType, func(ctx context.Context, task *asynqx.Task) error {
		attempts.Add(1)
		return handler(ctx, task)
	})
	mustEnqueue(t, c, asynqx.Job{Type: taskType, ID: id, Payload: []byte(`{"token":"secret"}`), MaxRetry: 1, Timeout: timeout})
	runServer(t, srv)

	eventually(t, 30*time.Second, "hook called", func() bool { return hook.Load() == 1 })
	eventually(t, 15*time.Second, "task gone", func() bool { return state(t, insp, asynqx.QueueDefault, id) == "absent" })
	if s := stats(t, insp, asynqx.QueueDefault); s.Archived != 0 {
		t.Errorf("archived = %d, want 0: the payload is kept in Asynq's archive", s.Archived)
	}
	if hook.Load() != 1 {
		t.Errorf("OnExhausted calls = %d, want 1", hook.Load())
	}
	err, _ := gotErr.Load().(error)
	if !errors.Is(err, asynqx.ErrDiscard) {
		t.Errorf("hook error = %v, want ErrDiscard", err)
	}
	return attempts.Load(), err
}

// A panic on every attempt: the first is retried, the last is deleted.
func testSensitivePanicOnLastAttempt(t *testing.T, redis asynqx.RedisOpt) {
	attempts, err := sensitiveRun(t, redis, "sensitive-panic", 0, func(context.Context, *asynqx.Task) error {
		panic("always")
	})
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2 (the first retried)", attempts)
	}
	if !errors.Is(err, asynqx.ErrPanic) {
		t.Errorf("hook error = %v, want it to keep ErrPanic", err)
	}
}

// A handler that runs to the task's timeout on every attempt: the first is
// retried, the last is deleted.
func testSensitiveTimeoutOnLastAttempt(t *testing.T, redis asynqx.RedisOpt) {
	attempts, err := sensitiveRun(t, redis, "sensitive-timeout", time.Second, func(ctx context.Context, _ *asynqx.Task) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2 (the first retried)", attempts)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("hook error = %v, want it to keep the deadline error", err)
	}
}

// A handler that ignores its context and blocks past the task's deadline on
// every attempt: runSensitive stops waiting at its own deadline, so the first
// attempt is retried and the last is deleted, not archived. The handlers are
// released when the test ends, so no goroutine outlives it.
func testSensitiveHandlerIgnoresContext(t *testing.T, redis asynqx.RedisOpt) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) }) // runs before the leak check
	attempts, err := sensitiveRun(t, redis, "sensitive-ignores-ctx", time.Second, func(context.Context, *asynqx.Task) error {
		<-release
		return nil
	})
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2 (the first retried)", attempts)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("hook error = %v, want the deadline error", err)
	}
}

// A sensitive task that fails once and then succeeds completes: only the
// last attempt is discarded.
func testSensitiveRetriesThenSucceeds(t *testing.T, redis asynqx.RedisOpt) {
	c := newClient(t, redis)
	var attempts, hook atomic.Int32
	srv := newServer(t, asynqx.ServerConfig{
		Redis:       redis,
		Backoff:     asynqx.BackoffConfig{Base: 100 * time.Millisecond, Max: 100 * time.Millisecond},
		OnExhausted: func(context.Context, asynqx.FailedTask) { hook.Add(1) },
	})
	srv.HandleSensitive(taskType, func(context.Context, *asynqx.Task) error {
		if attempts.Add(1) == 1 {
			panic("first attempt")
		}
		return nil
	})
	mustEnqueue(t, c, asynqx.Job{Type: taskType, ID: "sensitive-ok", MaxRetry: 3})
	runServer(t, srv)
	eventually(t, 30*time.Second, "retried to success", func() bool { return attempts.Load() == 2 })
	if hook.Load() != 0 {
		t.Errorf("OnExhausted fired %d times for a task that recovered", hook.Load())
	}
}
