package store_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/store"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

// What this file checks: until MongoDB is connected every call of the Wiring
// answers ErrNotReady (the archiver retries, the sink reports "not parked",
// the admin routes answer 503) instead of blocking or panicking; Run refuses
// an unset MONGO_URI and, while MongoDB is unreachable, keeps retrying until
// the process stops.

func TestWiring_EveryCallIsNotReadyBeforeTheConnection(t *testing.T) {
	w := store.New(config.MongoConfig{URI: "mongodb://127.0.0.1:1"})
	ctx := context.Background()

	require.ErrorIs(t, w.Ping(ctx), store.ErrNotReady)
	ok, err := w.ArchiveEvent(ctx, mongostore.Event{})
	require.ErrorIs(t, err, store.ErrNotReady)
	require.False(t, ok)
	ok, err = w.AppendAuditOnce(ctx, mongostore.AuditEntry{})
	require.ErrorIs(t, err, store.ErrNotReady)
	require.False(t, ok)
	id, err := w.AppendAudit(ctx, mongostore.AuditEntry{})
	require.ErrorIs(t, err, store.ErrNotReady)
	require.Empty(t, id)
	fe, err := w.ParkFailedEvent(ctx, mongostore.ParkInput{})
	require.ErrorIs(t, err, store.ErrNotReady)
	require.Nil(t, fe)
	page, err := w.ListFailedEvents(ctx, mongostore.FailedFilter{}, "", 10)
	require.ErrorIs(t, err, store.ErrNotReady)
	require.Nil(t, page)
	fe, err = w.GetFailedEvent(ctx, "e", "c")
	require.ErrorIs(t, err, store.ErrNotReady)
	require.Nil(t, fe)
	ok, err = w.MarkReplayed(ctx, "e", "c", time.Now())
	require.ErrorIs(t, err, store.ErrNotReady)
	require.False(t, ok)
	ap, err := w.ListAudit(ctx, mongostore.AuditFilter{}, "", 10)
	require.ErrorIs(t, err, store.ErrNotReady)
	require.Nil(t, ap)
}

func TestRun_WithoutMongoURIIsNotConfigured(t *testing.T) {
	err := store.New(config.MongoConfig{}).Run(context.Background(), slog.Default())
	require.ErrorIs(t, err, store.ErrNotConfigured)
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// An unreachable MongoDB is logged (without the URI) and retried; the store
// stays not ready, and Run returns nil once the process stops.
func TestRun_RetriesAnUnreachableMongoUntilStopped(t *testing.T) {
	var logs syncBuf
	w := store.New(config.MongoConfig{
		URI: "mongodb://user:secret@127.0.0.1:1/?directConnection=true", Database: "audit",
		ConnectTimeout: 100 * time.Millisecond, ServerSelectionTimeout: 100 * time.Millisecond, OpTimeout: 100 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx, slog.New(slog.NewTextHandler(&logs, nil))) }()

	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "mongodb unavailable") }, 10*time.Second, 20*time.Millisecond)
	require.ErrorIs(t, w.Ping(context.Background()), store.ErrNotReady)
	require.NotContains(t, logs.String(), "secret", "the URI's password is never logged")
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}
