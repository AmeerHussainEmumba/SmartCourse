//go:build integration

// What this file checks: when the handler succeeded but its response cannot
// be stored, the key is not released. A retry with the same key must not run
// the handler a second time (a second course). And when the key was taken
// over while the handler ran, storing matches no row: logged as lost
// ownership, not retried.
package idempotency_test

import (
	"bytes"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
)

// failCompletes makes every UPDATE that marks a key completed fail, as a
// database error during the bookkeeping would. Removed with the container.
func failCompletes(t *testing.T, h *harness) {
	t.Helper()
	for _, stmt := range []string{
		`CREATE FUNCTION course.fail_complete() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN RAISE EXCEPTION 'injected: cannot store the response'; END $$`,
		`CREATE TRIGGER fail_complete BEFORE UPDATE ON course.idempotency_keys
		 FOR EACH ROW WHEN (NEW.state = 'completed') EXECUTE FUNCTION course.fail_complete()`,
	} {
		if err := h.owner.Exec(stmt).Error; err != nil {
			t.Fatalf("install failing trigger: %v", err)
		}
	}
}

func TestCompleteFails_KeyStaysInProgress_RetryDoesNotRunAgain(t *testing.T) {
	h := newHarness(t)
	failCompletes(t, h)

	if rec := h.do(userA, "store-fails", `{}`); rec.Code != 201 {
		t.Fatalf("first: %d want 201 (the handler succeeded)", rec.Code)
	}
	var state string
	if err := h.db.Raw(`SELECT state FROM idempotency_keys WHERE key = 'store-fails'`).Scan(&state).Error; err != nil {
		t.Fatal(err)
	}
	if state != "in_progress" {
		t.Fatalf("key state = %q, want in_progress (not released)", state)
	}

	rec := h.do(userA, "store-fails", `{}`)
	if rec.Code != 409 {
		t.Errorf("retry: %d want 409 idempotency_request_in_progress", rec.Code)
	}
	if got := h.calls.Load(); got != 1 {
		t.Fatalf("handler ran %d times, want 1: the retry ran it again", got)
	}
}

// syncBuffer is a bytes.Buffer safe for the logger's concurrent writes.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// The key was claimed by another request while the handler ran (its lease
// ended): storing matches no row. That is logged at ERROR as lost ownership,
// not retried, and the new owner's row is left as it is.
func TestCompleteMatchesNoRow_LogsLostOwnership(t *testing.T) {
	h := newHarness(t)
	var logs syncBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	h.next = func(c *gin.Context, _ int32) {
		// Another request takes the key over: a new created_at.
		if err := h.db.Exec(`UPDATE idempotency_keys SET created_at = created_at + interval '1 second' WHERE key = 'lost'`).Error; err != nil {
			t.Errorf("take the key over: %v", err)
		}
		c.JSON(http.StatusCreated, gin.H{"ok": true})
	}
	if rec := h.do(userA, "lost", `{}`); rec.Code != 201 {
		t.Fatalf("first: %d want 201", rec.Code)
	}
	var state string
	if err := h.db.Raw(`SELECT state FROM idempotency_keys WHERE key = 'lost'`).Scan(&state).Error; err != nil {
		t.Fatal(err)
	}
	if state != "in_progress" {
		t.Errorf("key state = %q, want the new owner's in_progress row untouched", state)
	}
	out := logs.String()
	if n := strings.Count(out, "lost ownership of the key"); n != 1 {
		t.Errorf("lost-ownership ERROR lines = %d, want 1; logs:\n%s", n, out)
	}
	if !strings.Contains(out, "level=ERROR") {
		t.Errorf("not logged at ERROR; logs:\n%s", out)
	}
	if strings.Contains(out, "could not store the response") {
		t.Errorf("logged as a store failure (retried) instead of lost ownership; logs:\n%s", out)
	}
}
