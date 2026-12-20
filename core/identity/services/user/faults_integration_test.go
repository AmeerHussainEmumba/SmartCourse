//go:build integration

package user_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/dbfault"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// What this file checks: when any one statement of a user step fails (the
// database drops the connection, a lock wait times out), the step returns
// the error for the orchestrator to retry and commits nothing: the user keeps
// the role and status it had, and no flow result is stored, so the retry
// decides again from scratch. dbfault makes the chosen statement fail.

func (f fixture) roleStatus(t *testing.T, id uuid.UUID) (string, string) {
	t.Helper()
	var role, status string
	require.NoError(t, f.db.Raw(`SELECT coalesce(r.name, ''), u.status FROM users u LEFT JOIN user_roles ur ON ur.user_id = u.id LEFT JOIN roles r ON r.id = ur.role_id WHERE u.id = ?`, id).Row().Scan(&role, &status))
	return role, status
}

func (f fixture) results(t *testing.T, key string) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.Raw(`SELECT count(*) FROM flow_results WHERE key = ?`, key).Row().Scan(&n))
	return n
}

func TestDoActivate_AFailedStatementCommitsNothing(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	for _, stmt := range []string{
		"select pg_advisory_xact_lock(hashtextextended", // the step's own lock
		"select result from flow_results",
		"select 1 from users where id",
		"update users set status",
		"delete from email_verification_tokens",
		"select nextval('event_seq')",
		"insert into flow_results",
	} {
		t.Run(stmt, func(t *testing.T) {
			id := f.user(t, uuid.NewString()+"@example.com", domain.RoleStudent, domain.StatusPending)
			fl := step.Flow{Key: uuid.NewString(), WorkflowID: "activate-" + id.String(), Step: identityflow.ActivityActivateUser}
			faults.Fail(stmt)
			ev, err := f.kit.Users.DoActivate(context.Background(), fl, id)
			hits := faults.Hits()
			faults.Clear()
			require.Error(t, err)
			require.Nil(t, ev)
			require.Positive(t, hits, "the statement ran")
			_, status := f.roleStatus(t, id)
			require.Equal(t, "pending", status)
			require.Zero(t, f.results(t, fl.Key))

			// The retry, with the database back, activates.
			ev, err = f.kit.Users.DoActivate(context.Background(), fl, id)
			require.NoError(t, err)
			require.NotNil(t, ev)
		})
	}
}

func TestDoChangeRole_AFailedStatementCommitsNothing(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	// A second active admin, so demoting one is allowed.
	f.user(t, "other.admin@example.com", domain.RoleAdmin, domain.StatusActive)

	cases := []struct {
		stmt   string
		from   domain.Role
		status domain.Status
		in     func(target uuid.UUID) identityflow.RoleChangeInput
	}{
		{"select pg_advisory_xact_lock(hashtext('identity:admin-set'))", domain.RoleStudent, domain.StatusActive, nil},
		{"select 1 from users where id", domain.RoleStudent, domain.StatusActive, nil},
		{"where u.id =", domain.RoleStudent, domain.StatusActive, nil},
		{"insert into user_roles", domain.RoleStudent, domain.StatusActive, nil},
		{"update users set status", domain.RoleStudent, domain.StatusActive, nil},
		{"select nextval('event_seq')", domain.RoleStudent, domain.StatusActive, nil},
		// A deleted user brought back: the address check.
		{"from users where email =", domain.RoleStudent, domain.StatusDeleted, nil},
		// An active admin demoted: the last-admin count.
		{"select count(*) from user_roles", domain.RoleAdmin, domain.StatusActive, func(target uuid.UUID) identityflow.RoleChangeInput {
			return identityflow.RoleChangeInput{TargetUserID: target, Role: "student", Status: "active"}
		}},
	}
	for _, c := range cases {
		t.Run(c.stmt, func(t *testing.T) {
			target := f.user(t, uuid.NewString()+"@example.com", c.from, c.status)
			in := identityflow.RoleChangeInput{TargetUserID: target, Role: "instructor", Status: "active"}
			if c.in != nil {
				in = c.in(target)
			}
			in.ActorID = f.actor
			fl := flow()
			wantRole, wantStatus := f.roleStatus(t, target)
			faults.Fail(c.stmt)
			_, err := f.kit.Users.DoChangeRole(context.Background(), fl, in)
			hits := faults.Hits()
			faults.Clear()
			require.Error(t, err)
			require.Positive(t, hits, "the statement ran")
			role, status := f.roleStatus(t, target)
			require.Equal(t, wantRole, role)
			require.Equal(t, wantStatus, status)
			require.Zero(t, f.results(t, fl.Key))

			res, err := f.kit.Users.DoChangeRole(context.Background(), fl, in)
			require.NoError(t, err)
			require.True(t, res.Result.Changed)
		})
	}
}

// The first-admin path (no actor): counting the active admins can fail too.
func TestDoChangeRole_BootstrapCountFailureCommitsNothing(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	target := f.user(t, "first@example.com", domain.RoleStudent, domain.StatusActive)
	faults.Fail("select count(*) from user_roles")
	_, err := f.kit.Users.DoChangeRole(context.Background(), flow(), identityflow.RoleChangeInput{TargetUserID: target, Role: "admin", Status: "active"})
	faults.Clear()
	require.Error(t, err)
	role, _ := f.roleStatus(t, target)
	require.Equal(t, "student", role)
}

// The acting admin's entry is gone (a flush): their row is read instead, and
// a failure reading it refuses the step without changing anything.
func TestDoChangeRole_ActingAdminRowReadFailure(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	admin := f.user(t, "acting@example.com", domain.RoleAdmin, domain.StatusActive)
	target := f.user(t, "t@example.com", domain.RoleStudent, domain.StatusActive)
	require.NoError(t, f.kit.Entries.DeleteUser(context.Background(), admin))
	faults.Fail("where u.id =")
	_, err := f.kit.Users.DoChangeRole(context.Background(), flow(), identityflow.RoleChangeInput{ActorID: admin, TargetUserID: target, Role: "instructor", Status: "active"})
	faults.Clear()
	require.Error(t, err)
	role, _ := f.roleStatus(t, target)
	require.Equal(t, "student", role)

	// Read normally, the row says an active admin: the change goes through.
	res, err := f.kit.Users.DoChangeRole(context.Background(), flow(), identityflow.RoleChangeInput{ActorID: admin, TargetUserID: target, Role: "instructor", Status: "active"})
	require.NoError(t, err)
	require.True(t, res.Result.Changed)
}

func TestBootstrap_AFailedStatementCreatesNothing(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	for _, stmt := range []string{
		"select pg_advisory_xact_lock(hashtext('identity:admin-set'))",
		"where u.email =",
		"select count(*) from user_roles",
		"insert into users",
	} {
		t.Run(stmt, func(t *testing.T) {
			email := uuid.NewString() + "@example.com"
			faults.Fail(stmt)
			id, created, err := f.kit.Users.Bootstrap(context.Background(), email, "hash", "Admin")
			faults.Clear()
			require.Error(t, err)
			require.False(t, created)
			require.Equal(t, uuid.Nil, id)
			var n int
			require.NoError(t, f.db.Raw(`SELECT count(*) FROM users WHERE email = ?`, email).Row().Scan(&n))
			require.Zero(t, n)
		})
	}
}

// A half-done bootstrap (pending with a password, no link) is resumed; the
// two reads that decide it can fail.
func TestBootstrap_ResumeReadFailures(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	for _, stmt := range []string{"from email_verification_tokens where user_id", "select count(*) from user_roles"} {
		t.Run(stmt, func(t *testing.T) {
			email := uuid.NewString() + "@example.com"
			id := f.user(t, email, domain.RoleStudent, domain.StatusPending)
			faults.Fail(stmt)
			_, _, err := f.kit.Users.Bootstrap(context.Background(), email, "hash", "Admin")
			faults.Clear()
			require.Error(t, err)
			_, status := f.roleStatus(t, id)
			require.Equal(t, "pending", status)
		})
	}
}

func TestRestartStuckActivations_AFailedReadIsZeroAndTheError(t *testing.T) {
	f := setup(t)
	faults := dbfault.Install(t, f.db)
	faults.Fail("join email_verification_tokens")
	n, err := f.kit.Users.RestartStuckActivations(context.Background(), 10)
	require.Error(t, err)
	require.Zero(t, n)
}
