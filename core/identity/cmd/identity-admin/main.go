// Command identity-admin creates the platform's FIRST admin from environment
// credentials. The HTTP API can only grant admin to an existing admin, so
// something has to bootstrap one: tools/seed and the E2E harness call this
// (`docker compose run --rm identity-api identity-admin`).
//
//	IDENTITY_ADMIN_EMAIL     required
//	IDENTITY_ADMIN_PASSWORD  required; the registration rules (8 to 128 characters)
//	IDENTITY_ADMIN_NAME      optional, default "Administrator"
//
// It goes through the identity service layer, so the password is hashed with
// the real Argon2 settings (ARGON2_*) and the same events are published as for
// a registration followed by a role change: it starts BootstrapAdminWorkflow on
// Temporal, so identity-worker must be running to carry it out (the command
// waits for it, up to two minutes). Idempotent: an account with
// that email that already exists is left untouched and the command exits 0.
// The password and its hash are never printed or logged.
//
// Exit codes: 0 created or already exists, 1 failure, 2 missing or invalid input.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"

	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
)

const defaultName = "Administrator"

// bootstrapper is the part of *identity.Service the command uses.
// bootstrapper creates the first admin: the CLI's whole job.
type bootstrapper interface {
	Bootstrap(ctx context.Context, email, password, fullName string) (id uuid.UUID, created bool, err error)
}

// adminBootstrapper hashes the password and runs usersvc.Bootstrap.
type adminBootstrapper struct {
	svc   *usersvc.Service
	argon config.Argon2Config
}

func (b adminBootstrapper) Bootstrap(ctx context.Context, email, password, name string) (uuid.UUID, bool, error) {
	if len(password) < 8 || len(password) > 128 || !strings.Contains(email, "@") {
		return uuid.Nil, false, fmt.Errorf("invalid admin credentials: the email must be an address and the password 8 to 128 characters")
	}
	hash, err := auth.HashPassword(b.argon, password)
	if err != nil {
		return uuid.Nil, false, err
	}
	return b.svc.Bootstrap(ctx, email, hash, name)
}

func main() {
	os.Exit(run(context.Background(), os.Getenv, os.Stdout, os.Stderr, connect))
}

// connect builds the identity service on the configured Postgres and Redis and
// returns the function that closes them.
// requirements are the configuration groups the CLI needs: Postgres and Redis
// (the service it builds holds the users and the auth Redis entries) and Argon (it hashes
// the password). It signs no token, so JWT_PRIVATE_KEY is not required, and it
// neither reads nor writes Kafka or the object store.
var requirements = config.Requirements{Postgres: true, Redis: true, Argon: true, TemporalCodec: true}

// The Temporal settings are optional and defaulted (TEMPORAL_HOST_PORT, TEMPORAL_IDENTITY_TASK_QUEUE).

// loadConfig is the CLI's configuration loader.
func loadConfig() (*config.Config, error) { return config.LoadWith(requirements) }

func connect(_ context.Context) (bootstrapper, func(), error) {
	cfg, err := loadConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("configuration error: %w", err)
	}
	deps, err := infra.Connect(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to dependencies: %w", err)
	}
	tc, err := libtemporal.Connect(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("build temporal client: %w", err)
	}
	svc := adminBootstrapper{
		svc:   usersvc.NewService(deps.DB, auth.NewEntries(deps.Auth, cfg.AuthRedis), eventflow.TemporalRunner{Client: tc, Queue: cfg.Temporal.IdentityTaskQueue}),
		argon: cfg.Argon,
	}
	closeAll := func() {
		tc.Close()
		if sqlDB, err := deps.DB.DB(); err == nil {
			_ = sqlDB.Close()
		}
		deps.Close()
	}
	return svc, closeAll, nil
}

// run is main without the process: it returns the exit code.
func run(ctx context.Context, getenv func(string) string, stdout, stderr io.Writer, open func(context.Context) (bootstrapper, func(), error)) int {
	email := strings.TrimSpace(getenv("IDENTITY_ADMIN_EMAIL"))
	password := getenv("IDENTITY_ADMIN_PASSWORD")
	name := strings.TrimSpace(getenv("IDENTITY_ADMIN_NAME"))
	if email == "" || password == "" {
		_, _ = fmt.Fprintln(stderr, "identity-admin: IDENTITY_ADMIN_EMAIL and IDENTITY_ADMIN_PASSWORD are required")
		return 2
	}
	if name == "" {
		name = defaultName
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	svc, closeAll, err := open(ctx)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "identity-admin:", err)
		return 1
	}
	defer closeAll()

	id, created, err := svc.Bootstrap(ctx, email, password, name)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "identity-admin:", err)
		if isInputError(err) {
			return 2
		}
		return 1
	}
	if created {
		_, _ = fmt.Fprintf(stdout, "identity-admin: created admin %s (user id %s)\n", email, id)
		return 0
	}
	_, _ = fmt.Fprintf(stdout, "identity-admin: %s already exists (user id %s); bootstrap confirmed\n", email, id)
	return 0
}

// isInputError reports a validation failure (the registration rules) rather
// than an infrastructure one.
func isInputError(err error) bool {
	return strings.HasPrefix(err.Error(), "invalid admin credentials") || errors.Is(err, usersvc.ErrAdminExists) || errors.Is(err, usersvc.ErrEmailInUse)
}
