//go:build integration

package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/identitytest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// The CLI against a real database as the identity role: the first run creates
// the admin (activation and role change events, an Argon2id hash; the workflow
// runs in process, no Temporal server), the second is a no-op that exits 0, and
// neither prints the password.
func TestAdminCLI_CreatesTheFirstAdminOnceAgainstRealPostgres(t *testing.T) {
	tenv := testenv.Setup(t)
	db := tenv.ServiceDB(t, "identity")
	kit := identitytest.New(t, db, tenv.RDB)
	b := adminBootstrapper{svc: kit.Users, argon: identitytest.Argon()}
	open := func(context.Context) (bootstrapper, func(), error) { return b, func() {}, nil }
	m := map[string]string{"IDENTITY_ADMIN_EMAIL": "root@example.com", "IDENTITY_ADMIN_PASSWORD": secretPW, "IDENTITY_ADMIN_NAME": "Root"}

	var out1, err1 bytes.Buffer
	if code := run(context.Background(), env(m), &out1, &err1, open); code != 0 || !strings.Contains(out1.String(), "created admin") {
		t.Fatalf("first run: exit %d, out %q, err %q", code, out1.String(), err1.String())
	}
	var out2, err2 bytes.Buffer
	if code := run(context.Background(), env(m), &out2, &err2, open); code != 0 || !strings.Contains(out2.String(), "already exists") {
		t.Fatalf("second run: exit %d, out %q, err %q", code, out2.String(), err2.String())
	}
	for _, s := range []string{out1.String(), err1.String(), out2.String(), err2.String()} {
		if strings.Contains(s, secretPW) || strings.Contains(s, "argon2") {
			t.Fatalf("secret material in output: %q", s)
		}
	}
	var admins, users int
	var hash string
	db.Raw(`SELECT count(*) FROM user_roles ur JOIN users u ON u.id = ur.user_id WHERE ur.role_id = 3 AND u.status = 'active'`).Row().Scan(&admins)
	db.Raw(`SELECT count(*) FROM users`).Row().Scan(&users)
	db.Raw(`SELECT password_hash FROM users`).Row().Scan(&hash)
	if admins != 1 || users != 1 || len(kit.Flows.Events()) != 2 {
		t.Errorf("admins=%d users=%d events=%d, want 1/1/2", admins, users, len(kit.Flows.Events()))
	}
	if !strings.HasPrefix(hash, "$argon2id$") {
		t.Error("password is not stored as an Argon2id hash")
	}

	// A second admin cannot be bootstrapped: a usage error.
	other := map[string]string{"IDENTITY_ADMIN_EMAIL": "other@example.com", "IDENTITY_ADMIN_PASSWORD": secretPW}
	var out3, err3 bytes.Buffer
	if code := run(context.Background(), env(other), &out3, &err3, open); code != 2 {
		t.Fatalf("second admin: exit %d, want 2 (%s)", code, err3.String())
	}
}
