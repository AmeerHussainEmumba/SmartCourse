//go:build integration

package schemaisolation_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/identitytest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// identity-api connects as svc_identity (search_path identity,public). Every
// flow of the service must work with nothing else resolvable.
func TestSchemaIsolation_IdentityServiceMainFlows(t *testing.T) {
	env := testenv.Setup(t)
	conn := env.ServiceDB(t, "identity")
	ctx := context.Background()

	for _, q := range []string{`SELECT 1 FROM courses`, `SELECT 1 FROM enrollments`, `SELECT 1 FROM course_mirror`} {
		if err := conn.Exec(q).Error; err == nil {
			t.Fatalf("%q succeeded as svc_identity; isolation is broken", q)
		}
	}

	kit := identitytest.New(t, conn, env.RDB)
	link := func() string {
		var l mail.Link
		if err := json.Unmarshal(kit.Queue.Jobs[len(kit.Queue.Jobs)-1].Payload, &l); err != nil {
			t.Fatal(err)
		}
		return l.Token
	}
	must := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	must("Register", kit.Accounts.Register(ctx, "iso@example.com"))
	must("Resend", kit.Accounts.Resend(ctx, "iso@example.com"))
	_, err := kit.Accounts.Verify(ctx, link(), "correct-horse-battery", "Iso User")
	must("Verify", err)
	tok, err := kit.Sessions.Login(ctx, "ISO@example.com", "correct-horse-battery", "10.0.0.1")
	must("Login", err)
	tok, err = kit.Sessions.Refresh(ctx, tok.RefreshToken)
	must("Refresh", err)
	uid, sid, err := auth.ParseAccessToken(kit.JWT, tok.AccessToken)
	must("parse", err)
	_, err = kit.Users.ChangeRole(ctx, uuid.NewString(), kit.ActingAdmin(t), uid, domain.RoleInstructor, domain.StatusActive)
	must("ChangeRole", err)
	must("RequestReset", kit.Accounts.RequestReset(ctx, "iso@example.com"))
	must("ConfirmReset", kit.Accounts.ConfirmReset(ctx, link(), "another-long-password"))
	must("Logout", kit.Sessions.Logout(ctx, uid, sid))
	_, err = kit.Users.CleanupExpiredSignups(ctx, 10)
	must("Cleanup", err)
	_, err = kit.Sessions.PruneExpired(ctx, 10)
	must("PruneSessions", err)

	// The flows described two events (activation, role change) and stored their
	// results in identity's own flow_results through the service role, whose
	// search_path takes event_seq and flow_results from the identity schema.
	if n := len(kit.Flows.Events()); n != 2 {
		t.Fatalf("expected 2 identity events from the flows, got %d", n)
	}
	var n int64
	if err := conn.Raw(`SELECT count(*) FROM flow_results`).Row().Scan(&n); err != nil || n != 2 {
		t.Fatalf("expected 2 flow_results rows in the identity schema, got %d (%v)", n, err)
	}
}
