package failedevents

import (
	"context"
	"sync"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

// LazyStore is a Store that connects to MongoDB on first use, and again after a
// failure, instead of at process start: analytics-api must boot and serve
// every other route with MongoDB absent. Attempts are spaced by RetryEvery so
// a MongoDB outage costs one connect timeout per interval, not per request.
type LazyStore struct {
	cfg mongostore.Config
	// RetryEvery is the minimum gap between connection attempts (default 5s).
	RetryEvery time.Duration

	mu      sync.Mutex
	store   *mongostore.Store
	lastTry time.Time
	lastErr error
}

// NewLazyStore returns a LazyStore for cfg. Nothing is dialled until the first call.
func NewLazyStore(cfg mongostore.Config) *LazyStore {
	return &LazyStore{cfg: cfg, RetryEvery: 5 * time.Second}
}

func (l *LazyStore) get(ctx context.Context) (*mongostore.Store, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.store != nil {
		return l.store, nil
	}
	if !l.lastTry.IsZero() && time.Since(l.lastTry) < l.RetryEvery {
		return nil, l.lastErr
	}
	l.lastTry = time.Now()
	s, err := mongostore.Open(ctx, l.cfg)
	if err != nil {
		l.lastErr = err // never contains the URI
		return nil, err
	}
	l.store, l.lastErr = s, nil
	return s, nil
}

// SummarizeFailed implements Store.
func (l *LazyStore) SummarizeFailed(ctx context.Context) (*mongostore.FailedSummary, error) {
	s, err := l.get(ctx)
	if err != nil {
		return nil, err
	}
	return s.SummarizeFailed(ctx)
}

// Close disconnects if connected.
func (l *LazyStore) Close(ctx context.Context) error {
	l.mu.Lock()
	s := l.store
	l.store, l.lastErr, l.lastTry = nil, mongostore.ErrClosed, time.Now().Add(24*time.Hour)
	l.mu.Unlock()
	return s.Close(ctx) // nil-safe
}
