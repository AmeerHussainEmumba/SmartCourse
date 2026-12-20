package main

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// The CLI's own input check runs before any hashing or database work: a bad
// email or a password outside 8 to 128 characters is an input error (exit 2)
// and never reaches the service (a nil service here would panic).
func TestAdminBootstrapper_RejectsBadCredentialsBeforeTheService(t *testing.T) {
	b := adminBootstrapper{}
	for name, c := range map[string]struct{ email, pw string }{
		"short password": {"a@example.com", "1234567"},
		"long password":  {"a@example.com", strings.Repeat("p", 129)},
		"not an address": {"admin.example.com", "long enough pw"},
	} {
		t.Run(name, func(t *testing.T) {
			id, created, err := b.Bootstrap(context.Background(), c.email, c.pw, "Admin")
			if err == nil || !isInputError(err) || created || id != uuid.Nil {
				t.Fatalf("got %v, %v, %v; want an input error", id, created, err)
			}
		})
	}
}

// connect reports a configuration it cannot load, and a database it cannot
// reach, as errors (exit 1 through run), without starting anything.
func TestConnect_ConfigurationAndConnectionErrors(t *testing.T) {
	setOnly(t, ownEnv, "POSTGRES_DSN")
	if _, _, err := connect(context.Background()); err == nil || !strings.Contains(err.Error(), "configuration error") {
		t.Fatalf("missing POSTGRES_DSN: got %v", err)
	}

	setOnly(t, ownEnv, "")
	t.Setenv("POSTGRES_CONNECT_TIMEOUT", "1s")
	if _, _, err := connect(context.Background()); err == nil || !strings.Contains(err.Error(), "connect to dependencies") {
		t.Fatalf("unreachable Postgres: got %v", err)
	}
}
