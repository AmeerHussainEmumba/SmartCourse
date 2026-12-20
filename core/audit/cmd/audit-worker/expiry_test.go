package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

type fakeExpirer struct {
	results []int
	err     error
	calls   int
}

func (f *fakeExpirer) ExpireFailedEvents(context.Context, time.Time, int) (int, error) {
	f.calls++
	if f.calls > len(f.results) {
		return 0, f.err
	}
	return f.results[f.calls-1], nil
}

// One pass keeps deleting while a batch comes back full, and stops at a short
// batch or an error (the next tick retries).
func TestExpireAll_DrainsFullBatches(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	f := &fakeExpirer{results: []int{expiryBatch, expiryBatch, 3}}
	expireAll(context.Background(), f, logger)
	if f.calls != 3 {
		t.Fatalf("calls = %d, want 3", f.calls)
	}
	f = &fakeExpirer{results: []int{expiryBatch}, err: errors.New("mongo down")}
	expireAll(context.Background(), f, logger)
	if f.calls != 2 {
		t.Fatalf("calls = %d, want 2 (stop at the error)", f.calls)
	}
}
