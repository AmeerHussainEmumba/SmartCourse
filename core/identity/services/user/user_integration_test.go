//go:build integration

package user_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	userrepo "github.com/AmeerHussainEmumba/SmartCourse/core/identity/repository/user"
	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/identitytest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

type fixture struct {
	db  *gorm.DB
	rdb *redis.Client
	kit *identitytest.Kit
	// actor is an admin who may act (an active admin entry in Redis).
	actor uuid.UUID
}

func setup(t *testing.T) fixture {
	t.Helper()
	f := setupNoAdmin(t)
	f.actor = f.kit.ActingAdmin(t)
	return f
}

// setupNoAdmin is setup without the acting admin: no active admin exists (the
// bootstrap's starting point).
func setupNoAdmin(t *testing.T) fixture {
	t.Helper()
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	kit := identitytest.New(t, db, env.RDB)
	return fixture{db: db, rdb: env.RDB, kit: kit}
}

func (f fixture) user(t *testing.T, email string, role domain.Role, status domain.Status) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	roleID, _ := role.ID()
	require.NoError(t, f.db.Exec(`INSERT INTO users (id, email, password_hash, full_name, status) VALUES (?, ?, 'h', 'Name '||?, ?)`, id, email, email, string(status)).Error)
	require.NoError(t, f.db.Exec(`INSERT INTO user_roles (user_id, role_id) VALUES (?, ?)`, id, roleID).Error)
	return id
}

func flow() step.Flow {
	id := uuid.NewString()
	return step.Flow{Key: id, WorkflowID: "wf-" + id, Step: identityflow.ActivityChangeRole}
}

func TestDoActivate_ActivatesOnceAndRefusesWhatItCannot(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	id := f.user(t, "p@example.com", domain.RoleStudent, domain.StatusPending)
	require.NoError(t, f.db.Exec(`INSERT INTO email_verification_tokens (user_id, token_hash) VALUES (?, 'x')`, id).Error)
	ev, err := f.kit.Users.DoActivate(ctx, flow(), id)
	require.NoError(t, err)
	require.NotNil(t, ev)
	require.Equal(t, domain.EventUserActivated, ev.EventType)
	ev, err = f.kit.Users.DoActivate(ctx, flow(), id)
	require.NoError(t, err)
	require.Nil(t, ev, "an already active user changes nothing")
	_, err = f.kit.Users.DoActivate(ctx, flow(), uuid.New())
	require.ErrorIs(t, err, domain.ErrUserNotFound)
	noPw := uuid.Must(uuid.NewV7())
	require.NoError(t, f.db.Exec(`INSERT INTO users (id, email, status) VALUES (?, 'np@example.com', 'pending')`, noPw).Error)
	_, err = f.kit.Users.DoActivate(ctx, flow(), noPw)
	require.ErrorIs(t, err, domain.ErrNotPending)
}

// A role change deletes the user's entry (no entry is written), commits, and
// describes the full row; a retried step returns its first answer.
func TestDoChangeRole_DeletesTheEntryAndDescribesTheFullRow(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	id := f.user(t, "s@example.com", domain.RoleStudent, domain.StatusActive)
	sid := uuid.New()
	require.NoError(t, f.kit.Entries.Write(ctx, id, auth.UserEntry{Role: "student", Status: "active"}, sid, time.Minute))
	fl := flow()
	in := identityflow.RoleChangeInput{ActorID: f.actor, TargetUserID: id, Role: "instructor", Status: "active"}
	res, err := f.kit.Users.DoChangeRole(ctx, fl, in)
	require.NoError(t, err)
	require.Equal(t, identityflow.RoleChanged{Changed: true, PreviousRole: "student", PreviousStatus: "active", Role: "instructor", Status: "active"}, res.Result)
	look, _ := f.kit.Entries.Read(ctx, id, sid)
	require.False(t, look.Found, "the entry is deleted, and nothing writes it back")
	var st domain.UserState
	require.NoError(t, json.Unmarshal(res.Event.Payload, &st))
	require.Equal(t, "instructor", st.Role)
	require.Equal(t, "s@example.com", st.Email)

	again, err := f.kit.Users.DoChangeRole(ctx, fl, in)
	require.NoError(t, err)
	require.Equal(t, res.Event.EventID, again.Event.EventID, "a retried step returns the first answer")

	same, err := f.kit.Users.DoChangeRole(ctx, flow(), in)
	require.NoError(t, err)
	require.False(t, same.Result.Changed)
	require.Nil(t, same.Event)
}

func TestDoChangeRole_Refusals(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	// The acting admin is the only active admin: the last-admin cases are that
	// admin changing themselves.
	admin := f.actor
	pending := f.user(t, "pending@example.com", domain.RoleStudent, domain.StatusPending)
	for name, tc := range map[string]struct {
		in   identityflow.RoleChangeInput
		want error
	}{
		"last admin demoted":   {identityflow.RoleChangeInput{ActorID: f.actor, TargetUserID: admin, Role: "student", Status: "active"}, domain.ErrLastAdmin},
		"last admin suspended": {identityflow.RoleChangeInput{ActorID: f.actor, TargetUserID: admin, Role: "admin", Status: "suspended"}, domain.ErrLastAdmin},
		"unknown user":         {identityflow.RoleChangeInput{ActorID: f.actor, TargetUserID: uuid.New(), Role: "student", Status: "active"}, domain.ErrUserNotFound},
		"unknown role":         {identityflow.RoleChangeInput{ActorID: f.actor, TargetUserID: admin, Role: "root", Status: "active"}, domain.ErrUnknownRole},
		"pending user":         {identityflow.RoleChangeInput{ActorID: f.actor, TargetUserID: pending, Role: "admin", Status: "active"}, domain.ErrNotPending},
	} {
		_, err := f.kit.Users.DoChangeRole(ctx, flow(), tc.in)
		require.ErrorIs(t, err, tc.want, name)
	}
	_, err := f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{ActorID: f.actor, TargetUserID: admin, Role: "admin", Status: "pending"})
	require.Error(t, err, "pending is not a status an admin can set")
}

// Two admins demoting each other at once: the admin-set lock serialises them,
// so exactly one succeeds and one active admin remains.
func TestDoChangeRole_TwoAdminsCannotDemoteEachOtherToNone(t *testing.T) {
	f := setupNoAdmin(t)
	ctx := context.Background()
	a := f.user(t, "a@example.com", domain.RoleAdmin, domain.StatusActive)
	b := f.user(t, "b@example.com", domain.RoleAdmin, domain.StatusActive)
	errs := f.atOnce(t, []identityflow.RoleChangeInput{
		{ActorID: a, TargetUserID: b, Role: "student", Status: "active"},
		{ActorID: b, TargetUserID: a, Role: "student", Status: "active"},
	})
	require.Equal(t, 1, f.oneSucceeded(t, errs, domain.ErrNotAuthorized, domain.ErrLastAdmin))
	n, err := userrepo.New(f.db).CountActiveAdmins(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

// Two of three admins suspending each other at once: both pass the check made
// before the admin-set lock; the second to get the lock re-reads its own row,
// finds itself suspended, and is refused (409 not_authorized). A suspended admin
// never suspends anyone.
func TestDoChangeRole_MutualSuspendOnlyTheFirstCommits(t *testing.T) {
	f := setup(t) // the acting admin is the third, so neither change is the last admin
	ctx := context.Background()
	a := f.user(t, "a@example.com", domain.RoleAdmin, domain.StatusActive)
	b := f.user(t, "b@example.com", domain.RoleAdmin, domain.StatusActive)
	errs := f.atOnce(t, []identityflow.RoleChangeInput{
		{ActorID: a, TargetUserID: b, Role: "admin", Status: "suspended"},
		{ActorID: b, TargetUserID: a, Role: "admin", Status: "suspended"},
	})
	require.Equal(t, 1, f.oneSucceeded(t, errs, domain.ErrNotAuthorized))
	require.Equal(t, "1", f.scalar(t, `SELECT count(*) FROM users WHERE id IN (?, ?) AND status = 'suspended'`, a, b))
	n, err := userrepo.New(f.db).CountActiveAdmins(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, n, "the acting admin and the admin who acted first")
}

// atOnce runs the changes at the same time, each past the check made before
// the admin-set lock: the lock is held until every change waits on it.
func (f fixture) atOnce(t *testing.T, ins []identityflow.RoleChangeInput) []error {
	t.Helper()
	ctx := context.Background()
	tx := f.db.Begin()
	defer tx.Rollback()
	require.NoError(t, userrepo.New(tx).LockAdminSet(ctx))
	var wg sync.WaitGroup
	errs := make([]error, len(ins))
	for i, in := range ins {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = f.kit.Users.DoChangeRole(ctx, flow(), in)
		}()
	}
	require.Eventually(t, func() bool {
		var n int
		require.NoError(t, f.db.Raw(`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Row().Scan(&n))
		return n == len(ins)
	}, 10*time.Second, 20*time.Millisecond, "every change waits on the admin-set lock")
	require.NoError(t, tx.Rollback().Error)
	wg.Wait()
	return errs
}

// oneSucceeded counts the errors that are one of refusals and requires the
// others to be nil.
func (f fixture) oneSucceeded(t *testing.T, errs []error, refusals ...error) int {
	t.Helper()
	failed := 0
	for _, err := range errs {
		if err == nil {
			continue
		}
		refused := false
		for _, r := range refusals {
			refused = refused || errors.Is(err, r)
		}
		require.True(t, refused, "unexpected error: %v", err)
		failed++
	}
	return failed
}

// With a standby configured but not confirming, the delete fails and nothing
// commits: the old role is still in Postgres and the step can be retried.
func TestDoChangeRole_AnUnconfirmedDeleteCommitsNothing(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	id := f.user(t, "u@example.com", domain.RoleStudent, domain.StatusActive)
	strict := usersvc.NewService(f.db, auth.NewEntries(f.rdb, config.AuthRedisConfig{WaitReplicas: 1, WaitTimeout: 100 * time.Millisecond}), nil)
	_, err := strict.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{ActorID: f.actor, TargetUserID: id, Role: "instructor", Status: "active"})
	require.ErrorIs(t, err, auth.ErrNotConfirmed)
	u, err := f.kit.Users.Me(ctx, id)
	require.NoError(t, err)
	require.Equal(t, domain.RoleStudent, u.Role)
}

func TestChangeRole_ThroughTheWorkflow(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	id := f.user(t, "w@example.com", domain.RoleStudent, domain.StatusActive)
	req := uuid.New()
	rc, err := f.kit.Users.ChangeRole(ctx, req, f.actor, id, domain.RoleInstructor, domain.StatusActive)
	require.NoError(t, err)
	require.True(t, rc.Started)
	require.Equal(t, req, rc.RequestID)
	require.Len(t, f.kit.Flows.Events(), 1)
	st, err := f.kit.Flows.Lookup(ctx, identityflow.RoleChangeWorkflowID(req.String()))
	require.NoError(t, err)
	require.Equal(t, id.String(), st.Memo[identityflow.RoleChangeMemoTarget], "the run carries its target for the status read")
	v, err := f.kit.Users.RoleChangeStatus(ctx, id, req)
	require.NoError(t, err)
	require.Equal(t, usersvc.RequestCompleted, v.State)
	require.Equal(t, domain.RoleInstructor, v.User.Role)
	// No change: answered at once with the user, no workflow, no event.
	same := uuid.New()
	rc, err = f.kit.Users.ChangeRole(ctx, same, f.actor, id, domain.RoleInstructor, domain.StatusActive)
	require.NoError(t, err)
	require.False(t, rc.Started)
	require.Equal(t, domain.RoleInstructor, rc.User.Role)
	require.Len(t, f.kit.Flows.Events(), 1)
	_, err = f.kit.Users.RoleChangeStatus(ctx, id, same)
	require.ErrorContains(t, err, "not_found", "a no-op starts no run, so it has no status")
	_, err = f.kit.Users.ChangeRole(ctx, uuid.New(), f.actor, id, "root", domain.StatusActive)
	require.ErrorIs(t, err, domain.ErrUnknownRole)
	p := f.user(t, "pp@example.com", domain.RoleStudent, domain.StatusPending)
	_, err = f.kit.Users.ChangeRole(ctx, uuid.New(), f.actor, p, domain.RoleAdmin, domain.StatusActive)
	require.ErrorIs(t, err, domain.ErrUserNotFound)
}

// ChangeRole returns once the workflow has started; RoleChangeStatus reads it:
// pending while it runs, completed with the user's role and status now,
// rejected with the deciding step's refusal, failed when it ended without
// deciding, and not found for an unknown request or another user's.
func TestRoleChangeStatus_FollowsTheRun(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.kit.Flows.Hold(identityflow.RoleChangeWorkflowName)
	id := f.user(t, "held@example.com", domain.RoleStudent, domain.StatusActive)

	req := uuid.New()
	rc, err := f.kit.Users.ChangeRole(ctx, req, f.actor, id, domain.RoleInstructor, domain.StatusActive)
	require.NoError(t, err)
	require.True(t, rc.Started)
	v, err := f.kit.Users.RoleChangeStatus(ctx, id, req)
	require.NoError(t, err)
	require.Equal(t, usersvc.RoleChangeView{State: usersvc.RequestPending}, v)
	u, err := f.kit.Users.Me(ctx, id)
	require.NoError(t, err)
	require.Equal(t, domain.RoleStudent, u.Role, "ChangeRole did not wait for the change")

	notFound := func(target, request uuid.UUID) {
		t.Helper()
		_, err := f.kit.Users.RoleChangeStatus(ctx, target, request)
		ae, ok := apperrors.As(err)
		require.True(t, ok, "%v", err)
		require.Equal(t, 404, ae.HTTPStatus)
	}
	notFound(id, uuid.New())
	notFound(f.user(t, "other@example.com", domain.RoleStudent, domain.StatusActive), req)

	require.NoError(t, f.kit.Flows.Release(identityflow.RoleChangeWorkflowID(req.String())))
	v, err = f.kit.Users.RoleChangeStatus(ctx, id, req)
	require.NoError(t, err)
	require.Equal(t, usersvc.RequestCompleted, v.State)
	require.Equal(t, domain.RoleInstructor, v.User.Role)
	require.Equal(t, domain.StatusActive, v.User.Status)

	// An actor who is no longer an admin: the deciding step refuses.
	demoted := f.user(t, "demoted@example.com", domain.RoleInstructor, domain.StatusActive)
	require.NoError(t, f.kit.Entries.Write(ctx, demoted, auth.UserEntry{Role: "instructor", Status: "active"}, uuid.New(), time.Minute))
	refused := uuid.New()
	_, err = f.kit.Users.ChangeRole(ctx, refused, demoted, id, domain.RoleStudent, domain.StatusActive)
	require.NoError(t, err, "the refusal is the run's, not the start's")
	require.NoError(t, f.kit.Flows.Release(identityflow.RoleChangeWorkflowID(refused.String())))
	v, err = f.kit.Users.RoleChangeStatus(ctx, id, refused)
	require.NoError(t, err)
	require.Equal(t, usersvc.RequestRejected, v.State)
	require.Equal(t, domain.ErrNotAuthorized.Code, v.Reason)
	require.Equal(t, domain.ErrNotAuthorized.Message, v.Message)
	require.Zero(t, v.User)

	// A run that ended without deciding.
	failed := uuid.New()
	_, err = f.kit.Users.ChangeRole(ctx, failed, f.actor, id, domain.RoleStudent, domain.StatusActive)
	require.NoError(t, err)
	f.kit.Flows.Fail(identityflow.RoleChangeWorkflowID(failed.String()))
	v, err = f.kit.Users.RoleChangeStatus(ctx, id, failed)
	require.NoError(t, err)
	require.Equal(t, usersvc.RequestFailed, v.State)
	require.Equal(t, usersvc.CodeWorkflowFailed, v.Reason)
	u, err = f.kit.Users.Me(ctx, id)
	require.NoError(t, err)
	require.Equal(t, domain.RoleInstructor, u.Role)
}

// Without a runner (the internal API's service) ChangeRole and its status read
// answer 503 rather than panic.
func TestChangeRole_NoRunnerIs503(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	id := f.user(t, "nr@example.com", domain.RoleStudent, domain.StatusActive)
	svc := usersvc.NewService(f.db, f.kit.Entries, nil)
	_, err := svc.ChangeRole(ctx, uuid.New(), f.actor, id, domain.RoleInstructor, domain.StatusActive)
	require.ErrorIs(t, err, apperrors.ErrUnavailable)
	_, err = svc.RoleChangeStatus(ctx, id, uuid.New())
	require.ErrorIs(t, err, apperrors.ErrUnavailable)
	// A no-op needs no runner.
	rc, err := svc.ChangeRole(ctx, uuid.New(), f.actor, id, domain.RoleStudent, domain.StatusActive)
	require.NoError(t, err)
	require.False(t, rc.Started)
}

func TestList_KeysetPagesAndFilter(t *testing.T) {
	f := setupNoAdmin(t) // the acting admin would be one more listed user
	ctx := context.Background()
	for _, e := range []string{"ann@example.com", "bob@example.com", "cat@example.com"} {
		f.user(t, e, domain.RoleStudent, domain.StatusActive)
	}
	f.user(t, "pending@example.com", domain.RoleStudent, domain.StatusPending)
	page, err := f.kit.Users.List(ctx, userrepo.ListFilter{Limit: 2})
	require.NoError(t, err)
	require.Len(t, page, 2)
	next, err := f.kit.Users.List(ctx, userrepo.ListFilter{Limit: 2, After: &page[1].ID})
	require.NoError(t, err)
	require.Len(t, next, 1, "pending users are not listed")
	found, err := f.kit.Users.List(ctx, userrepo.ListFilter{Limit: 10, Query: "BOB"})
	require.NoError(t, err)
	require.Len(t, found, 1)
	none, err := f.kit.Users.List(ctx, userrepo.ListFilter{Limit: 10, Query: "%"})
	require.NoError(t, err)
	require.Empty(t, none, "LIKE wildcards in the query are literal")
}

func TestBootstrap_CreatesTheFirstAdminOnce(t *testing.T) {
	f := setupNoAdmin(t)
	ctx := context.Background()
	hash, _ := auth.HashPassword(identitytest.Argon(), "password123")
	id, created, err := f.kit.Users.Bootstrap(ctx, "Root@Example.com", hash, "Root")
	require.NoError(t, err)
	require.True(t, created)
	u, err := f.kit.Users.Me(ctx, id)
	require.NoError(t, err)
	require.Equal(t, domain.RoleAdmin, u.Role)
	require.Equal(t, domain.StatusActive, u.Status)
	types := []string{}
	for _, e := range f.kit.Flows.Events() {
		types = append(types, e.EventType)
	}
	require.Equal(t, []string{domain.EventUserActivated, domain.EventUserRoleChanged}, types, "both events, in order")

	again, created, err := f.kit.Users.Bootstrap(ctx, "root@example.com", hash, "Root")
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, id, again)
	_, _, err = f.kit.Users.Bootstrap(ctx, "other@example.com", hash, "Other")
	require.ErrorIs(t, err, usersvc.ErrAdminExists)
}

// The bootstrap never changes someone else's account: an existing student's
// email is refused; a bootstrap that stopped halfway (pending, with the
// password) is resumed.
func TestBootstrap_ExistingEmails(t *testing.T) {
	f := setupNoAdmin(t)
	ctx := context.Background()
	f.user(t, "student@example.com", domain.RoleStudent, domain.StatusActive)
	hash, _ := auth.HashPassword(identitytest.Argon(), "password123")
	_, _, err := f.kit.Users.Bootstrap(ctx, "student@example.com", hash, "Root")
	require.ErrorIs(t, err, usersvc.ErrEmailInUse)
	half := f.user(t, "half@example.com", domain.RoleStudent, domain.StatusPending)
	id, created, err := f.kit.Users.Bootstrap(ctx, "half@example.com", hash, "Root")
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, half, id)
	u, err := f.kit.Users.Me(ctx, id)
	require.NoError(t, err)
	require.Equal(t, domain.RoleAdmin, u.Role)
	require.Equal(t, domain.StatusActive, u.Status)
}

// A deleted user whose email someone else has taken since cannot be made
// active again: 409, nothing changes.
func TestDoChangeRole_ReactivatingADeletedUserWhoseEmailIsTaken(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	gone := f.user(t, "reuse@example.com", domain.RoleStudent, domain.StatusDeleted)
	f.user(t, "reuse@example.com", domain.RoleStudent, domain.StatusActive)
	_, err := f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{ActorID: f.actor, TargetUserID: gone, Role: "student", Status: "active"})
	require.ErrorIs(t, err, domain.ErrEmailTaken)
}

// The ChangeRole step is the deciding step: it re-reads the acting admin's
// entry first, before any lock, and refuses an admin who may no longer act
// (409 not_authorized); nothing changes. With no actor, only the first admin
// can be made.
func TestDoChangeRole_ReReadsTheActingAdmin(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	target := f.user(t, "t@example.com", domain.RoleStudent, domain.StatusActive)
	root := f.user(t, "root@example.com", domain.RoleAdmin, domain.StatusActive)
	entry := func(role, status string) uuid.UUID {
		id := uuid.New()
		require.NoError(t, f.kit.Entries.Write(ctx, id, auth.UserEntry{Role: role, Status: status}, uuid.New(), time.Minute))
		return id
	}
	// Hold the admin-set lock: a refusal must come before any lock, so it is
	// answered at once.
	tx := f.db.Begin()
	defer tx.Rollback()
	require.NoError(t, userrepo.New(tx).LockAdminSet(ctx))
	for name, actor := range map[string]uuid.UUID{
		"no entry (signed out or revoked)": uuid.New(),
		"demoted to instructor":            entry("instructor", "active"),
		"suspended admin":                  entry("admin", "suspended"),
	} {
		short, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := f.kit.Users.DoChangeRole(short, flow(), identityflow.RoleChangeInput{ActorID: actor, TargetUserID: target, Role: "instructor", Status: "active"})
		cancel()
		require.ErrorIs(t, err, domain.ErrNotAuthorized, name)
	}
	require.NoError(t, tx.Rollback().Error)

	// A missing entry (a Redis flush) falls back to the actor's row, as
	// identity's middleware does: an admin row may act, another row may not.
	inst := f.user(t, "inst@example.com", domain.RoleInstructor, domain.StatusActive)
	require.NoError(t, f.kit.Entries.DeleteUser(ctx, inst))
	_, err := f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{ActorID: inst, TargetUserID: target, Role: "instructor", Status: "active"})
	require.ErrorIs(t, err, domain.ErrNotAuthorized, "an instructor row with no entry")
	require.NoError(t, f.kit.Entries.DeleteUser(ctx, root))
	_, err = f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{ActorID: root, TargetUserID: target, Role: "instructor", Status: "active"})
	require.NoError(t, err, "an admin row with no entry")
	_, err = f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{ActorID: root, TargetUserID: target, Role: "student", Status: "active"})
	require.NoError(t, err)

	// A stale entry still saying active admin, over a row suspended since:
	// the row, re-read under the admin-set lock, refuses.
	stale := f.user(t, "stale@example.com", domain.RoleAdmin, domain.StatusSuspended)
	require.NoError(t, f.kit.Entries.Write(ctx, stale, auth.UserEntry{Role: "admin", Status: "active"}, uuid.New(), time.Minute))
	_, err = f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{ActorID: stale, TargetUserID: target, Role: "admin", Status: "active"})
	require.ErrorIs(t, err, domain.ErrNotAuthorized, "a suspended admin row behind a stale entry")

	// No actor: not a way around the check.
	_, err = f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{TargetUserID: target, Role: "instructor", Status: "active"})
	require.ErrorIs(t, err, domain.ErrNotAuthorized)
	_, err = f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{TargetUserID: target, Role: "admin", Status: "active"})
	require.ErrorIs(t, err, domain.ErrNotAuthorized, "with an active admin, the bootstrap's change is refused")
	u, err := f.kit.Users.Me(ctx, target)
	require.NoError(t, err)
	require.Equal(t, domain.RoleStudent, u.Role)
	require.Equal(t, "2", f.scalar(t, `SELECT count(*) FROM flow_results`), "only the two changes the row-only admin made")

	// The API refuses a request with no caller before starting anything.
	_, err = f.kit.Users.ChangeRole(ctx, uuid.New(), uuid.Nil, target, domain.RoleInstructor, domain.StatusActive)
	require.ErrorIs(t, err, domain.ErrNotAuthorized)
	require.Empty(t, f.kit.Flows.Events())
}

// The identity-admin CLI died after saving the first admin and before starting
// the bootstrap: the sweeper never activates that user (it has no verification
// link), and running the CLI again resumes the bootstrap. A clicked signup
// (pending, with a password and its link) is someone else's account.
func TestBootstrap_TheSweeperLeavesAHalfDoneBootstrapToTheCLI(t *testing.T) {
	f := setupNoAdmin(t)
	ctx := context.Background()
	hash, _ := auth.HashPassword(identitytest.Argon(), "password123")
	id := uuid.Must(uuid.NewV7())
	require.NoError(t, userrepo.New(f.db).InsertVerified(ctx, id, "root@example.com", hash, "Root"))
	require.NoError(t, f.db.Exec(`UPDATE users SET created_at = now() - interval '1 hour'`).Error)
	n, err := f.kit.Users.RestartStuckActivations(ctx, 10)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Empty(t, f.kit.Flows.Events())

	again, created, err := f.kit.Users.Bootstrap(ctx, "root@example.com", hash, "Root")
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, id, again)
	u, err := f.kit.Users.Me(ctx, id)
	require.NoError(t, err)
	require.Equal(t, domain.RoleAdmin, u.Role)
	require.Equal(t, domain.StatusActive, u.Status)

	clicked := f.user(t, "clicked@example.com", domain.RoleStudent, domain.StatusPending)
	require.NoError(t, f.db.Exec(`INSERT INTO email_verification_tokens (user_id, token_hash) VALUES (?, 'y')`, clicked).Error)
	_, _, err = f.kit.Users.Bootstrap(ctx, "clicked@example.com", hash, "Root")
	require.ErrorIs(t, err, usersvc.ErrEmailInUse)
}

// A bootstrap that stopped halfway (pending, with the password) is not resumed
// once another admin is active: the promotion would be refused after the
// activation committed. Nothing changes and no event is described.
func TestBootstrap_ResumeRefusedWhenAnAdminExists(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.user(t, "root@example.com", domain.RoleAdmin, domain.StatusActive)
	half := f.user(t, "half@example.com", domain.RoleStudent, domain.StatusPending)
	hash, _ := auth.HashPassword(identitytest.Argon(), "password123")
	_, _, err := f.kit.Users.Bootstrap(ctx, "half@example.com", hash, "Root")
	require.ErrorIs(t, err, usersvc.ErrAdminExists)
	require.Equal(t, "pending", f.scalar(t, `SELECT status FROM users WHERE id = ?`, half))
	require.Empty(t, f.kit.Flows.Events())
}

// An admin changing themselves is checked on their locked row, not their
// entry: the step deletes that entry, so a retry after an attempt that deleted
// it without committing must not be refused. A self-change by a row that is
// no longer an active admin is refused.
func TestDoChangeRole_SelfChangeRetriedAfterTheEntryWasDeleted(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	f.user(t, "root@example.com", domain.RoleAdmin, domain.StatusActive)
	me := f.user(t, "me@example.com", domain.RoleAdmin, domain.StatusActive)
	// The first attempt deleted the entry and failed before committing: no
	// entry, the row still an active admin.
	_, found, err := f.kit.Entries.ReadUser(ctx, me)
	require.NoError(t, err)
	require.False(t, found)
	res, err := f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{ActorID: me, TargetUserID: me, Role: "instructor", Status: "active"})
	require.NoError(t, err)
	require.True(t, res.Result.Changed)
	u, err := f.kit.Users.Me(ctx, me)
	require.NoError(t, err)
	require.Equal(t, domain.RoleInstructor, u.Role)

	// Now an instructor, even with a stale admin entry: refused by the row.
	require.NoError(t, f.kit.Entries.Write(ctx, me, auth.UserEntry{Role: "admin", Status: "active"}, uuid.New(), time.Minute))
	_, err = f.kit.Users.DoChangeRole(ctx, flow(), identityflow.RoleChangeInput{ActorID: me, TargetUserID: me, Role: "admin", Status: "active"})
	require.ErrorIs(t, err, domain.ErrNotAuthorized)
}

func (f fixture) scalar(t *testing.T, q string, args ...any) string {
	t.Helper()
	var s string
	require.NoError(t, f.db.Raw(q, args...).Row().Scan(&s))
	return s
}
