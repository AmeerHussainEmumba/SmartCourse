//go:build integration

// What this file checks: when the handler succeeded but its response cannot
// be stored, the key is not released. A retry with the same key must not run
// the handler a second time (a second course).
package idempotency_test

import (
	"testing"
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
