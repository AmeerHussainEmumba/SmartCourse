// Package identitytest builds identity's services for tests: fast argon2, a
// fresh Ed25519 key, short session settings, and the identity workflows run in
// process (no Temporal) with their events recorded.
package identitytest

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	accountsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/account"
	sessionsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/session"
	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Argon is a fast argon2id setting for tests.
func Argon() config.Argon2Config {
	return config.Argon2Config{MemoryKiB: 8 * 1024, Iterations: 1, Parallelism: 1, SaltLength: 16, KeyLength: 32, MaxConcurrent: 4}
}

// JWT is a fresh signing configuration.
func JWT(t testing.TB) config.JWTConfig {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	return config.JWTConfig{
		KeyID: "test", PrivateKey: priv, PublicKeys: map[string]ed25519.PublicKey{"test": priv.Public().(ed25519.PublicKey)},
		Issuer: "smartcourse", Audience: "smartcourse-api", AccessTokenTTL: 15 * time.Minute,
	}
}

// Session is the session settings of the tests (a cap of 3 sessions).
func Session() config.SessionConfig {
	return config.SessionConfig{
		RefreshKey: []byte("0123456789abcdef0123456789abcdef"),
		IdleTTL:    7 * 24 * time.Hour, MaxTTL: 30 * 24 * time.Hour, MaxPerUser: 3, RefreshConcurrency: 8,
	}
}

// Queue records the jobs the services enqueue (link mails).
type Queue struct{ Jobs []asynqx.Job }

// Enqueue records j.
func (q *Queue) Enqueue(_ context.Context, j asynqx.Job) (asynqx.Result, error) {
	q.Jobs = append(q.Jobs, j)
	return asynqx.Result{}, nil
}

// Kit is identity's services wired for a test.
type Kit struct {
	JWT      config.JWTConfig
	Session  config.SessionConfig
	Entries  *auth.Entries
	Flows    *eventflowtest.Inline
	Queue    *Queue
	Accounts *accountsvc.Service
	Sessions *sessionsvc.Service
	Users    *usersvc.Service
	db       *gorm.DB
}

// New builds a Kit on db (the identity role's connection) and rdb (the auth
// Redis, also used for limits).
func New(t testing.TB, db *gorm.DB, rdb *redis.Client) *Kit {
	t.Helper()
	k := &Kit{JWT: JWT(t), Session: Session(), Entries: auth.NewEntries(rdb, config.AuthRedisConfig{}), Queue: &Queue{}, db: db}
	argon := Argon()
	k.Flows = eventflowtest.NewInline()
	k.Users = usersvc.NewService(db, k.Entries, k.Flows)
	Steps(k.Flows, k.Users)
	k.Sessions = sessionsvc.NewService(db, k.Entries, rdb, k.JWT, k.Session, argon, auth.NewArgonGate(argon))
	k.Accounts = accountsvc.NewService(db, k.Entries, rdb, k.Queue, k.Flows, argon, auth.NewArgonGate(argon))
	return k
}

// ActingAdmin is the id of an admin who may act: an active admin row in
// Postgres (what a role change's deciding step re-reads under the admin-set
// lock) and an active admin authorization entry in Redis (what it reads before
// that lock). It counts as an active admin.
func (k *Kit) ActingAdmin(t testing.TB) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	adminID, _ := domain.RoleAdmin.ID()
	if err := k.db.Exec(`INSERT INTO users (id, email, password_hash, full_name, status) VALUES (?, ?, 'h', 'Acting admin', 'active')`, id, id.String()+"@acting.example.com").Error; err != nil {
		t.Fatal(err)
	}
	if err := k.db.Exec(`INSERT INTO user_roles (user_id, role_id) VALUES (?, ?)`, id, adminID).Error; err != nil {
		t.Fatal(err)
	}
	if err := k.Entries.Write(context.Background(), id, auth.UserEntry{Role: "admin", Status: "active"}, uuid.New(), time.Hour); err != nil {
		t.Fatal(err)
	}
	return id
}

// Steps registers the identity workflows' steps on flows, as the orchestrator
// would run them: activation, role change, and the bootstrap (both, in order).
func Steps(flows *eventflowtest.Inline, users *usersvc.Service) {
	flows.On(identityflow.ActivateWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
		var in identityflow.ActivateInput
		if err := json.Unmarshal(raw, &in); err != nil {
			return eventflow.Outcome{}, err
		}
		ev, err := users.DoActivate(ctx, f, in.UserID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(map[string]string{"user_id": in.UserID.String()}, ev)
	})
	flows.On(identityflow.RoleChangeWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
		var in identityflow.RoleChangeInput
		if err := json.Unmarshal(raw, &in); err != nil {
			return eventflow.Outcome{}, err
		}
		res, err := users.DoChangeRole(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(res.Result, res.Event)
	})
	flows.On(identityflow.BootstrapAdminWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
		var in identityflow.BootstrapInput
		if err := json.Unmarshal(raw, &in); err != nil {
			return eventflow.Outcome{}, err
		}
		ev, err := users.DoActivate(ctx, step.Flow{Key: f.Key + "/activate", WorkflowID: f.WorkflowID, Step: identityflow.ActivityActivateUser}, in.UserID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		res, err := users.DoChangeRole(ctx, step.Flow{Key: f.Key + "/role", WorkflowID: f.WorkflowID, Step: identityflow.ActivityChangeRole},
			identityflow.RoleChangeInput{TargetUserID: in.UserID, Role: "admin", Status: "active"})
		if err != nil {
			return eventflow.Outcome{}, err
		}
		out, err := eventflow.NewOutcome(res.Result, ev)
		if err == nil && res.Event != nil {
			out.Events = append(out.Events, *res.Event)
		}
		return out, err
	})
}
