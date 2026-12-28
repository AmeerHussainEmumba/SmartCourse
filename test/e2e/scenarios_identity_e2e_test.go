//go:build e2e

package e2e_test

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// TestE2E_S02_IdentitySurfaceAndHousekeeping walks identity-api's account
// routes, the admin's user list and role changes with their refusals, and the
// scheduled housekeeping of every worker.
//
// The workers run their prune jobs every minute (JOBS_PRUNE_INTERVAL and
// JOBS_IDEMPOTENCY_PRUNE_INTERVAL=1m). Rows the jobs must remove are aged in
// the database at the start (the test owns the clock no other way): the
// sessions of a user the test never touches again, idle for 8 days (so only
// the prune job can remove them), a reset link 2 hours old, a signup whose link is 2 days
// old, a notification delivery 31 days old, a deleted course's analytics
// tombstone 91 days old, Idempotency-Key answers 25 hours old and workflow
// step results 8 days old.
//
// Assertions:
//   - Signup: a malformed email 400; an active address 202 with no mail
//     (checked once the link-mail queue is empty); a
//     resend for a pending address mails a new link (202), for an unknown one
//     202 and nothing; the expired link 410 link_expired; an unknown token 400
//     link_invalid; a short password 400; a used link 400.
//   - Password reset: request 202 (a mail), for an unknown address 202 (no
//     mail); confirm with an unknown token 400, a short password 400; confirm
//     204 ends every session (old refresh and access tokens 401); the new
//     password logs in and the old one does not; the link cannot be reused.
//   - Sessions: logout 204, the token is 401 afterwards (logout again 401); a
//     forged refresh token 401; a refresh token used twice ends the session
//     (the rotated one is 401 too); the expired session's refresh 401.
//   - Login budget: the first five wrong passwords from one address are 401,
//     the sixth within a minute is 429.
//   - Admin users: paged by cursor, filtered by q; q longer than 200 and a bad
//     cursor 400; a student 403. Role changes: an unknown role 400, a
//     malformed id 400, an unknown user 404, a fresh pending signup 404
//     not_found exactly like an unknown id (it is not a user anyone else
//     knows yet) and stays pending with its role unchanged, the last admin's
//     demotion 202 then rejected last_admin on the status read, a no-op 200.
//     The changes that run the workflow answer 202 and their status read
//     (GET /admin/users/{id}/role-changes/{requestId}) turns completed.
//   - Confirming a link answers 202 activating; the login is retried until
//     it answers 200.
//   - Suspending a student withdraws their enrollment; suspending an
//     instructor archives their live course (the role change's course step);
//     a deleted user whose email was taken by a new signup cannot be restored
//     (202, then rejected email_taken).
//   - Within three minutes every aged row is gone and the fresh ones stay.
func TestE2E_S02_IdentitySurfaceAndHousekeeping(t *testing.T) {
	s := harness.Start(t, harness.Options{WorkerEnv: map[string]string{
		"JOBS_PRUNE_INTERVAL":             "1m",
		"JOBS_IDEMPOTENCY_PRUNE_INTERVAL": "1m",
	}})
	a := api{t}
	I := s.IdentityURL + "/api/v1"
	adminToken := s.AdminToken(t)
	inst := s.NewInstructor(t)
	stu := s.NewStudentNamed(t, "Identity")
	course := s.PublishedCourse(t, inst, 1)
	enr := s.Enroll(t, stu, course)
	s.WaitSettled(t, time.Minute)

	// ---- age the rows the jobs must remove ----
	exec := func(q string, args ...any) int64 {
		t.Helper()
		res := s.DB().Exec(q, args...)
		if res.Error != nil {
			t.Fatalf("%s: %v", q, res.Error)
		}
		return res.RowsAffected
	}
	_, old := loginRaw(s, stu.Email) // a second session, to be idle for 8 days
	var oldSession uuid.UUID
	if err := s.DB().Raw(`SELECT id FROM identity.sessions WHERE user_id = ? ORDER BY created_at DESC LIMIT 1`, stu.ID).Row().Scan(&oldSession); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE identity.sessions SET rotated_at = now() - interval '8 days' WHERE id = ?`, oldSession)
	// The prune check uses the sessions of a user the test never touches
	// again: the student's own sessions also end by the refresh below, the
	// password reset and the suspension, so only the job can remove these.
	idle := s.NewStudentNamed(t, "Idle")
	if exec(`UPDATE identity.sessions SET rotated_at = now() - interval '8 days' WHERE user_id = ?`, idle.ID) == 0 {
		t.Fatal("no session of the idle user to age")
	}
	if exec(`UPDATE notification.deliveries SET created_at = now() - interval '31 days' WHERE recipient_id = ?`, stu.ID) == 0 {
		t.Fatal("no delivery to age")
	}
	tomb := uuid.New()
	exec(`INSERT INTO analytics.course_mirror (course_id, status, last_event_seq, updated_at) VALUES (?, 'deleted', 1, now() - interval '91 days')`, tomb)
	if exec(`UPDATE course.idempotency_keys SET created_at = now() - interval '25 hours' WHERE user_id = ?`, inst.ID) == 0 {
		t.Error("no Idempotency-Key answer to age")
	}
	agedFlows := map[string]int64{}
	for _, schema := range []string{"course", "identity"} {
		agedFlows[schema] = exec(`UPDATE ` + schema + `.flow_results SET created_at = now() - interval '8 days'`)
	}
	pending := "pending-" + uuid.NewString()[:8] + "@e2e.example.test"
	a.call("signup", "POST", I+"/auth/register", "", map[string]string{"email": pending}, 202, "")
	expiredToken, err := s.Mailpit.LinkToken(pending, "Confirm", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE identity.email_verification_tokens SET created_at = now() - interval '2 days' WHERE user_id = (SELECT id FROM identity.users WHERE email = ?)`, pending)

	// ---- signup refusals ----
	a.call("signup with a malformed email", "POST", I+"/auth/register", "", map[string]string{"email": "not-an-email"}, 400, "")
	a.call("signup of an active address", "POST", I+"/auth/register", "", map[string]string{"email": stu.Email}, 202, "")
	a.call("expired link", "POST", I+"/auth/verify-email/confirm", "", map[string]string{"token": expiredToken, "password": harness.Password, "full_name": "Late"}, 410, "link_expired")
	a.call("unknown link", "POST", I+"/auth/verify-email/confirm", "", map[string]string{"token": "nope", "password": harness.Password, "full_name": "X"}, 400, "link_invalid")
	second := "resend-" + uuid.NewString()[:8] + "@e2e.example.test"
	a.call("signup 2", "POST", I+"/auth/register", "", map[string]string{"email": second}, 202, "")
	if _, err := s.Mailpit.LinkToken(second, "Confirm", time.Minute); err != nil {
		t.Fatal(err)
	}
	a.call("resend", "POST", I+"/auth/verify-email/resend", "", map[string]string{"email": second}, 202, "")
	a.call("resend for an unknown address", "POST", I+"/auth/verify-email/resend", "", map[string]string{"email": "nobody-" + uuid.NewString()[:6] + "@e2e.example.test"}, 202, "")
	a.call("resend for an active address", "POST", I+"/auth/verify-email/resend", "", map[string]string{"email": stu.Email}, 202, "")
	a.call("resend malformed", "POST", I+"/auth/verify-email/resend", "", map[string]string{"email": "x"}, 400, "")
	harness.Eventually(t, time.Minute, "the resent link", func() error {
		if msgs, err := s.Mailpit.MessagesToWithSubject(second, "Confirm"); err != nil || len(msgs) != 2 {
			return harness.Errf("%d mails (err %v), want 2", len(msgs), err)
		}
		return nil
	})
	link, err := s.Mailpit.LinkToken(second, "Confirm", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	a.call("short password", "POST", I+"/auth/verify-email/confirm", "", map[string]string{"token": link, "password": "short", "full_name": "X"}, 400, "")
	confirm(t, s, link, "Resent")
	// The login is the activation's status read: 401 until it commits.
	if code, raw, err := s.WaitActive(second); err != nil {
		t.Fatalf("the resent link's account did not become active: HTTP %d %s (err %v)", code, raw, err)
	}
	s.Login(t, second)
	a.call("used link", "POST", I+"/auth/verify-email/confirm", "", map[string]string{"token": link, "password": harness.Password, "full_name": "Again"}, 400, "link_invalid")
	// A mail still queued would arrive after the count: wait for the link-mail
	// queue to drain before asserting the active address got nothing more.
	waitLinkMailQueueEmpty(t, s)
	if msgs, err := s.Mailpit.MessagesToWithSubject(stu.Email, "Confirm"); err != nil || len(msgs) != 1 {
		t.Errorf("an active address got %d signup mails (err %v), want only its own first one", len(msgs), err)
	}

	// ---- sessions ----
	sess := s.Login(t, stu.Email)
	a.call("logout", "POST", I+"/auth/logout", sess.Token, nil, 204, "")
	a.call("token after logout", "GET", I+"/me", sess.Token, nil, 401, "")
	a.call("logout again", "POST", I+"/auth/logout", sess.Token, nil, 401, "")
	a.call("logout without a token", "POST", I+"/auth/logout", "", nil, 401, "")
	a.call("forged refresh token", "POST", I+"/auth/refresh", "", map[string]string{"refresh_token": "forged.token"}, 401, "")
	a.call("refresh without a token", "POST", I+"/auth/refresh", "", map[string]string{}, 400, "")
	if code, _, raw := refreshRaw(s, old.Refresh); code != http.StatusUnauthorized {
		t.Errorf("refresh of a session idle for 8 days: %d %s, want 401", code, raw)
	}
	reuse := s.Login(t, stu.Email)
	code, rotated, raw := refreshRaw(s, reuse.RefreshToken)
	if code != http.StatusOK {
		t.Fatalf("refresh: %d %s", code, raw)
	}
	if code, _, _ := refreshRaw(s, reuse.RefreshToken); code != http.StatusUnauthorized {
		t.Errorf("a refresh token used twice: %d, want 401", code)
	}
	if code, _, _ := refreshRaw(s, rotated.Refresh); code != http.StatusUnauthorized {
		t.Errorf("the rotated token after a reuse ended the session: %d, want 401", code)
	}
	ip := "10.250.0.1"
	var last int
	for i := 0; i < 6; i++ {
		r, err := harness.DoFull("POST", I+"/auth/login", "", map[string]string{"email": inst.Email, "password": "wrong-password-1"}, map[string]string{"X-Forwarded-For": ip})
		if err != nil {
			t.Fatal(err)
		}
		if i < 5 && r.Status != http.StatusUnauthorized {
			t.Errorf("wrong password %d from one address: %d %s, want 401", i+1, r.Status, r.Body)
		}
		last = r.Status
	}
	if last != http.StatusTooManyRequests {
		t.Errorf("sixth wrong password from one address: %d, want 429", last)
	}
	a.call("login malformed", "POST", I+"/auth/login", "", map[string]string{"email": "x"}, 400, "")
	a.call("login unknown account", "POST", I+"/auth/login", "", map[string]string{"email": "ghost-" + uuid.NewString()[:6] + "@e2e.example.test", "password": "whatever-123"}, 401, "invalid_credentials")

	// ---- password reset ----
	before := s.Login(t, stu.Email)
	a.call("reset request", "POST", I+"/auth/password-reset/request", "", map[string]string{"email": stu.Email}, 202, "")
	a.call("reset request for an unknown address", "POST", I+"/auth/password-reset/request", "", map[string]string{"email": "ghost-" + uuid.NewString()[:6] + "@e2e.example.test"}, 202, "")
	a.call("reset request malformed", "POST", I+"/auth/password-reset/request", "", map[string]string{"email": "x"}, 400, "")
	reset, err := s.Mailpit.LinkToken(stu.Email, "Reset", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	const newPassword = "another-horse-battery-2"
	a.call("reset with an unknown token", "POST", I+"/auth/password-reset/confirm", "", map[string]string{"token": "nope", "new_password": newPassword}, 400, "link_invalid")
	a.call("reset with a short password", "POST", I+"/auth/password-reset/confirm", "", map[string]string{"token": reset, "new_password": "short"}, 400, "")
	a.call("reset", "POST", I+"/auth/password-reset/confirm", "", map[string]string{"token": reset, "new_password": newPassword}, 204, "")
	a.call("reset link reused", "POST", I+"/auth/password-reset/confirm", "", map[string]string{"token": reset, "new_password": newPassword}, 400, "link_invalid")
	a.call("access token after the reset", "GET", I+"/me", before.Token, nil, 401, "")
	if code, _, _ := refreshRaw(s, before.RefreshToken); code != http.StatusUnauthorized {
		t.Errorf("refresh after the reset: %d, want 401", code)
	}
	if code, _ := loginRaw(s, stu.Email); code != http.StatusUnauthorized {
		t.Errorf("login with the old password after the reset: %d, want 401", code)
	}
	code, raw, _ = harness.Do("POST", I+"/auth/login", "", map[string]string{"email": stu.Email, "password": newPassword})
	if code != http.StatusOK {
		t.Errorf("login with the new password: %d %s", code, raw)
	}
	// An expired reset link (2 hours old) for the instructor: refused, then pruned.
	a.call("reset request 2", "POST", I+"/auth/password-reset/request", "", map[string]string{"email": inst.Email}, 202, "")
	instReset, err := s.Mailpit.LinkToken(inst.Email, "Reset", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE identity.password_reset_tokens SET created_at = now() - interval '2 hours' WHERE user_id = ?`, inst.ID)
	a.call("expired reset link", "POST", I+"/auth/password-reset/confirm", "", map[string]string{"token": instReset, "new_password": newPassword}, 400, "link_invalid")

	// ---- admin users ----
	U := I + "/admin/users"
	n, next := pageOf(a.call("users page 1", "GET", U+"?limit=1", adminToken, nil, 200, ""))
	if n != 1 || next == "" {
		t.Errorf("users page 1: %d items, cursor %q", n, next)
	} else {
		a.call("users page 2", "GET", U+"?limit=1&cursor="+url.QueryEscape(next), adminToken, nil, 200, "")
	}
	if n, _ := pageOf(a.call("users by q", "GET", U+"?q="+url.QueryEscape(stu.Email), adminToken, nil, 200, "")); n != 1 {
		t.Errorf("users matching %s: %d, want 1", stu.Email, n)
	}
	if n, _ := pageOf(a.call("users by an underscore", "GET", U+"?q=%25_%25", adminToken, nil, 200, "")); n != 0 {
		t.Errorf("q of LIKE wildcards matched %d users, want 0 (escaped)", n)
	}
	a.call("users q too long", "GET", U+"?q="+strings.Repeat("a", 201), adminToken, nil, 400, "")
	a.call("users bad cursor", "GET", U+"?cursor=!!", adminToken, nil, 400, "")
	a.call("users as a student", "GET", U, s.Login(t, second).Token, nil, 403, "")
	R := func(id string) string { return U + "/" + id + "/role" }
	a.call("unknown role", "PATCH", R(stu.ID.String()), adminToken, map[string]string{"role": "wizard", "status": "active"}, 400, "")
	a.call("malformed user id", "PATCH", R("x"), adminToken, map[string]string{"role": "student", "status": "active"}, 400, "")
	a.call("unknown user", "PATCH", R(uuid.NewString()), adminToken, map[string]string{"role": "student", "status": "active"}, 404, "")
	// A pending signup is not a user anyone else knows yet: the role change
	// answers exactly as for an unknown id (404 not_found, the API does not
	// tell the two apart), and the row stays pending. A fresh signup, not the
	// aged one the prune job may already have removed.
	fresh := "pending-fresh-" + uuid.NewString()[:8] + "@e2e.example.test"
	a.call("fresh signup", "POST", I+"/auth/register", "", map[string]string{"email": fresh}, 202, "")
	var pendingID string
	if err := s.DB().Raw(`SELECT id::text FROM identity.users WHERE email = ? AND status = 'pending'`, fresh).Row().Scan(&pendingID); err != nil {
		t.Fatalf("the fresh pending signup's row: %v", err)
	}
	a.call("pending user", "PATCH", R(pendingID), adminToken, map[string]string{"role": "instructor", "status": "active"}, 404, "not_found")
	if n := s.MustCount(t, `SELECT count(*) FROM identity.users WHERE id = ? AND status = 'pending'`, pendingID); n != 1 {
		t.Errorf("the pending user after the refused role change: %d pending rows, want 1 (unchanged)", n)
	}
	if n := s.MustCount(t, `SELECT count(*) FROM identity.user_roles ur JOIN identity.roles r ON r.id = ur.role_id WHERE ur.user_id = ? AND r.name = 'instructor'`, pendingID); n != 0 {
		t.Errorf("the pending user became an instructor through the refused change")
	}
	adminUser := s.Login(t, s.AdminEmail())
	// The last-admin rule is decided by the workflow: 202, then the status
	// read says rejected with reason last_admin.
	if r, err := s.TryChangeRole(adminToken, adminUser.ID, "student", "active"); err != nil || r.HTTP != http.StatusAccepted || r.Status != "rejected" || r.Reason != "last_admin" {
		t.Errorf("last admin demoted: %+v (err %v), want 202 then rejected last_admin", r, err)
	}
	// Nothing to change: 200 with the user, no workflow, no Location.
	a.call("no-op change", "PATCH", R(stu.ID.String()), adminToken, map[string]string{"role": "student", "status": "active"}, 200, "")

	// ---- suspensions and deletion ----
	changeRole(t, s, adminToken, stu.ID, "student", "suspended")
	harness.Eventually(t, 2*time.Minute, "the suspended student's enrollment withdrawn", func() error {
		if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE id = ? AND withdrawn_at IS NOT NULL`, enr); n != 1 {
			return harness.Errf("still active")
		}
		return nil
	})
	changeRole(t, s, adminToken, inst.ID, "instructor", "suspended")
	harness.Eventually(t, 2*time.Minute, "the suspended instructor's course archived", func() error {
		if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ? AND archived_at IS NOT NULL AND lifecycle_workflow_id IS NULL`, course.ID); n != 1 {
			return harness.Errf("not archived yet")
		}
		return nil
	})
	gone := s.NewStudentNamed(t, "Deleted")
	changeRole(t, s, adminToken, gone.ID, "student", "deleted")
	// The address is free again: a new signup takes it (its link is the
	// second Confirm mail to the address).
	a.call("signup with a deleted user's email", "POST", I+"/auth/register", "", map[string]string{"email": gone.Email}, 202, "")
	harness.Eventually(t, time.Minute, "the new signup's link", func() error {
		if msgs, err := s.Mailpit.MessagesToWithSubject(gone.Email, "Confirm"); err != nil || len(msgs) != 2 {
			return harness.Errf("%d mails (err %v), want 2", len(msgs), err)
		}
		return nil
	})
	reborn, err := s.Mailpit.LinkToken(gone.Email, "Confirm", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	confirm(t, s, reborn, "Reborn")
	if code, raw, err := s.WaitActive(gone.Email); err != nil {
		t.Fatalf("the new account did not become active: HTTP %d %s (err %v)", code, raw, err)
	}
	// The workflow decides the email clash: 202, then the status read says
	// rejected with reason email_taken.
	if r, err := s.TryChangeRole(adminToken, gone.ID, "student", "active"); err != nil || r.HTTP != http.StatusAccepted || r.Status != "rejected" || r.Reason != "email_taken" {
		t.Errorf("restore a user whose email was taken: %+v (err %v), want 202 then rejected email_taken", r, err)
	}

	// ---- housekeeping ----
	harness.Eventually(t, 3*time.Minute, "the prune jobs to remove every aged row", func() error {
		checks := []struct {
			what string
			q    string
			args []any
		}{
			{"idle session", `SELECT count(*) FROM identity.sessions WHERE user_id = ?`, []any{idle.ID}},
			{"expired signup", `SELECT count(*) FROM identity.users WHERE email = ?`, []any{pending}},
			{"expired reset link", `SELECT count(*) FROM identity.password_reset_tokens WHERE user_id = ?`, []any{inst.ID}},
			{"old delivery", `SELECT count(*) FROM notification.deliveries WHERE recipient_id = ? AND created_at < now() - interval '30 days'`, []any{stu.ID}},
			{"analytics tombstone", `SELECT count(*) FROM analytics.course_mirror WHERE course_id = ?`, []any{tomb}},
			{"old Idempotency-Key answers", `SELECT count(*) FROM course.idempotency_keys WHERE created_at < now() - interval '24 hours'`, nil},
			{"old course step results", `SELECT count(*) FROM course.flow_results WHERE created_at < now() - interval '7 days'`, nil},
			{"old identity step results", `SELECT count(*) FROM identity.flow_results WHERE created_at < now() - interval '7 days'`, nil},
		}
		var left []string
		for _, c := range checks {
			if n := s.MustCount(t, c.q, c.args...); n != 0 {
				left = append(left, fmt.Sprintf("%s (%d)", c.what, n))
			}
		}
		if len(left) > 0 {
			return harness.Errf("still there: %s", strings.Join(left, ", "))
		}
		return nil
	})
	if agedFlows["course"] == 0 || agedFlows["identity"] == 0 {
		t.Errorf("aged step results: %v, want some in each schema", agedFlows)
	}
	if n := s.MustCount(t, `SELECT count(*) FROM identity.users WHERE email = ?`, second); n != 1 {
		t.Errorf("an active signup was removed by the cleanup")
	}
}

// changeRole sends PATCH /admin/users/{id}/role: a 202 is followed to its
// status read until completed, a no-op 200 is accepted. Anything else fails
// the test (harness.ChangeRole).
func changeRole(t *testing.T, s *harness.Stack, adminToken string, user uuid.UUID, role, status string) {
	t.Helper()
	s.ChangeRole(t, adminToken, user, role, status)
}

// confirm posts a verification link's token with the password and name and
// checks the answer: 202 {status: activating}, no Location.
func confirm(t *testing.T, s *harness.Stack, token, name string) {
	t.Helper()
	res, err := harness.DoFull("POST", s.IdentityURL+"/api/v1/auth/verify-email/confirm", "",
		map[string]string{"token": token, "password": harness.Password, "full_name": name}, nil)
	if err != nil {
		t.Fatalf("confirm the link: %v", err)
	}
	if err := harness.CheckActivating(res); err != nil {
		t.Fatalf("confirm the link: %v", err)
	}
}

// waitLinkMailQueueEmpty waits until identity's link-mail queue (Asynq queue
// identity:critical in the queues Redis) holds no pending, active, scheduled
// or retrying task: every queued signup or reset mail has been sent or given
// up.
func waitLinkMailQueueEmpty(t *testing.T, s *harness.Stack) {
	t.Helper()
	ctx := context.Background()
	const q = "asynq:{identity:critical}:"
	harness.Eventually(t, time.Minute, "the link-mail queue to drain", func() error {
		lists := []string{"pending", "active"}
		sets := []string{"scheduled", "retry"}
		for _, k := range lists {
			if n, err := s.Env.RDB.LLen(ctx, q+k).Result(); err != nil || n != 0 {
				return harness.Errf("%s: %d (err %v)", k, n, err)
			}
		}
		for _, k := range sets {
			if n, err := s.Env.RDB.ZCard(ctx, q+k).Result(); err != nil || n != 0 {
				return harness.Errf("%s: %d (err %v)", k, n, err)
			}
		}
		return nil
	})
}
