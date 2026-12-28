//go:build e2e

package e2e_test

import (
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// The reviewer's race and halfway scenarios: two requests that meet in the
// middle of a flow, and a flow whose process dies in the middle. Each scenario
// stops a flow at a known statement with a row lock the test holds (no hook in
// the product), does the other thing, then lets the flow go and asserts the
// end state and that every event happened once.

// tokens is one login or refresh answer.
type tokens struct {
	Access, Refresh string
}

func refreshRaw(s *harness.Stack, refresh string) (int, tokens, []byte) {
	code, raw, err := harness.Do("POST", s.IdentityURL+"/api/v1/auth/refresh", "", map[string]string{"refresh_token": refresh})
	if err != nil {
		return 0, tokens{}, []byte(err.Error())
	}
	var r struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(raw, &r)
	return code, tokens{r.AccessToken, r.RefreshToken}, raw
}

func loginRaw(s *harness.Stack, email string) (int, tokens) {
	code, raw, err := harness.Do("POST", s.IdentityURL+"/api/v1/auth/login", "", map[string]string{"email": email, "password": harness.Password})
	if err != nil {
		return 0, tokens{}
	}
	var r struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(raw, &r)
	return code, tokens{r.AccessToken, r.RefreshToken}
}

// createCourseAs is POST /courses (the instructor-only write) with token.
func createCourseAs(s *harness.Stack, token string) int {
	r, err := harness.DoFull("POST", s.CourseURL+"/api/v1/courses", token, courseBody("Race"), map[string]string{"Idempotency-Key": uuid.NewString()})
	if err != nil {
		return 0
	}
	return r.Status
}

// meRole is GET /me's role, or "" with the status when it is not 200.
func meRole(s *harness.Stack, token string) (int, string) {
	code, raw, err := harness.Do("GET", s.IdentityURL+"/api/v1/me", token, nil)
	if err != nil || code != http.StatusOK {
		return code, ""
	}
	var m struct {
		Role string `json:"role"`
	}
	_ = json.Unmarshal(raw, &m)
	return code, m.Role
}

// setRoleAsync sends PATCH /admin/users/{id}/role (202 at once) and polls its
// Location until the change is decided; the outcome comes on the channel.
func setRoleAsync(s *harness.Stack, adminToken string, user uuid.UUID, role, status string) <-chan harness.RoleChange {
	out := make(chan harness.RoleChange, 1)
	go func() {
		r, err := s.TryChangeRole(adminToken, user, role, status)
		if err != nil {
			r.Reason = err.Error()
		}
		out <- r
	}()
	return out
}

func waitUserState(t *testing.T, s *harness.Stack, user uuid.UUID, status string) {
	t.Helper()
	harness.Eventually(t, 2*time.Minute, "user "+user.String()+" "+status, func() error {
		var got string
		if err := s.DB().Raw(`SELECT status FROM identity.users WHERE id = ?`, user).Row().Scan(&got); err != nil {
			return err
		}
		if got != status {
			return harness.Errf("status %s", got)
		}
		return nil
	})
}

func waitUserRole(t *testing.T, s *harness.Stack, user *harness.User, role string) {
	t.Helper()
	harness.Eventually(t, 2*time.Minute, "role "+role+" committed", func() error {
		var got string
		err := s.DB().Raw(`SELECT r.name FROM identity.user_roles ur JOIN identity.roles r ON r.id = ur.role_id WHERE ur.user_id = ?`, user.ID).Row().Scan(&got)
		if err != nil {
			return err
		}
		if got != role {
			return harness.Errf("role %s", got)
		}
		return nil
	})
}

// TestE2E_R01_RefreshAndLogoutDuringRoleChange: a refresh and a logout that
// arrive while a role change (and then a suspension) is halfway through its
// deciding step.
//
// Steps:
//  1. An instructor holds three sessions (A, B, C). The test share-locks the
//     user row, so the admin's demotion to student blocks in the ChangeRole
//     step (it takes the row FOR UPDATE) after its workflow started. The
//     PATCH answered 202 at once; its status read says pending until the
//     step commits, then completed.
//  2. While it is blocked: session A refreshes, session B logs out.
//  3. The lock is released; the demotion commits.
//  4. The same for a second instructor who is suspended: session A refreshes
//     during the stall.
//
// Assertions:
//   - During the stall the change has not happened: A's refresh is answered
//     (200) and B's logout is 204; neither waits for the change.
//   - After the commit no token of the user writes as an instructor: the token
//     A got mid-change, C's untouched token, and A's next refresh are all
//     refused on POST /courses (401 or 403, never 201); A's next refresh says
//     "student" on GET /me.
//   - B stays logged out: its access token is 401 and its refresh token 401.
//   - Exactly one user_role_changed event for each user.
//   - The suspended user: the refresh after the commit is 401 and ends the
//     session (a second refresh is 401 too); login is 401.
func TestE2E_R01_RefreshAndLogoutDuringRoleChange(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	adminToken := s.AdminToken(t)

	run := func(t *testing.T, newStatus string) {
		inst := s.NewInstructor(t)
		_, a := loginRaw(s, inst.Email)
		_, b := loginRaw(s, inst.Email)
		_, c := loginRaw(s, inst.Email)
		if a.Access == "" || b.Access == "" || c.Access == "" {
			t.Fatal("three logins of the instructor")
		}
		if code := createCourseAs(s, c.Access); code != http.StatusCreated {
			t.Fatalf("instructor writes before the change: %d", code)
		}

		lock := s.HoldRowLock(t, `SELECT 1 FROM identity.users WHERE id = ? FOR SHARE`, inst.ID)
		role, status := "student", "active"
		if newStatus == "suspended" {
			role, status = "instructor", "suspended"
		}
		patched := setRoleAsync(s, adminToken, inst.ID, role, status)
		s.WaitBlockedOn(t, "FROM users WHERE id", time.Minute)

		// The refresh share-locks the user row too, which does not conflict
		// with the test's lock: it is expected to answer during the stall. If it
		// queues behind the waiting change instead, it is decided after the
		// commit; both orders are correct, and each has its expected answer.
		type refreshed struct {
			code int
			tok  tokens
			raw  []byte
		}
		rc := make(chan refreshed, 1)
		go func() {
			c, tk, r := refreshRaw(s, a.Refresh)
			rc <- refreshed{c, tk, r}
		}()
		var mid refreshed
		duringStall := false
		select {
		case mid = <-rc:
			duringStall = true
		case <-time.After(10 * time.Second):
			t.Logf("the refresh waited for the role change")
		}
		if newStatus == "active" {
			lc, _, err := harness.Do("POST", s.IdentityURL+"/api/v1/auth/logout", b.Access, nil)
			if err != nil || lc != http.StatusNoContent {
				t.Fatalf("logout during the stalled change: HTTP %d (err %v), want 204", lc, err)
			}
		}
		lock.Release()
		if !duringStall {
			select {
			case mid = <-rc:
			case <-time.After(time.Minute):
				t.Fatal("the refresh never answered")
			}
		}
		switch {
		case duringStall && mid.code != http.StatusOK:
			t.Errorf("refresh during the stalled change: HTTP %d %s, want 200 (the change has not committed)", mid.code, mid.raw)
		case !duringStall && newStatus == "suspended" && mid.code != http.StatusUnauthorized:
			t.Errorf("refresh decided after the suspension: HTTP %d %s, want 401", mid.code, mid.raw)
		case !duringStall && newStatus == "active" && mid.code != http.StatusOK:
			t.Errorf("refresh decided after the demotion: HTTP %d %s, want 200", mid.code, mid.raw)
		}
		midA := mid.tok
		if midA.Refresh == "" {
			midA.Refresh = a.Refresh
		}
		if newStatus == "suspended" {
			waitUserState(t, s, inst.ID, "suspended")
		} else {
			waitUserRole(t, s, inst, "student")
		}
		select {
		case pc := <-patched:
			if pc.HTTP != http.StatusAccepted || pc.Status != "completed" || pc.Role != role || pc.UserStatus != status {
				t.Errorf("PATCH role ended %+v, want 202 then completed %s/%s", pc, role, status)
			}
		case <-time.After(time.Minute):
			t.Error("PATCH role never answered")
		}

		for name, tok := range map[string]string{"mid-change token": midA.Access, "untouched token": c.Access, "first token": a.Access} {
			if tok == "" {
				continue
			}
			if code := createCourseAs(s, tok); code == http.StatusCreated || code >= 500 {
				t.Errorf("%s after the change: POST /courses %d, want 401 or 403", name, code)
			}
		}
		code, nextA, raw := refreshRaw(s, midA.Refresh)
		if newStatus == "suspended" {
			if code != http.StatusUnauthorized {
				t.Errorf("refresh of a suspended user: HTTP %d %s, want 401", code, raw)
			}
			if code, _, _ := refreshRaw(s, midA.Refresh); code != http.StatusUnauthorized {
				t.Errorf("second refresh of the ended session: %d, want 401", code)
			}
			if code, _ := loginRaw(s, inst.Email); code != http.StatusUnauthorized {
				t.Errorf("login of a suspended user: %d, want 401", code)
			}
			if code, _ := meRole(s, c.Access); code != http.StatusUnauthorized {
				t.Errorf("GET /me with a suspended user's token: %d, want 401", code)
			}
		} else {
			if code != http.StatusOK {
				t.Fatalf("refresh after the demotion: HTTP %d %s, want 200", code, raw)
			}
			if _, r := meRole(s, nextA.Access); r != "student" {
				t.Errorf("GET /me after the demotion and a refresh: role %q, want student", r)
			}
			if code := createCourseAs(s, nextA.Access); code != http.StatusForbidden {
				t.Errorf("a demoted user's refreshed token: POST /courses %d, want 403", code)
			}
			if code, _ := meRole(s, b.Access); code != http.StatusUnauthorized {
				t.Errorf("logged-out access token: GET /me %d, want 401", code)
			}
			if code, _, _ := refreshRaw(s, b.Refresh); code != http.StatusUnauthorized {
				t.Errorf("logged-out refresh token: %d, want 401", code)
			}
		}
		s.WaitEventsSent(t, time.Minute)
		if n := len(eventsOf(t, s, "identity.user_role_changed", "user_id", inst.ID.String())); n != 2 {
			// one for the promotion by NewInstructor, one for this change
			t.Errorf("%d user_role_changed events for the user, want 2 (promotion and this change)", n)
		}
	}
	t.Run("demotion", func(t *testing.T) { run(t, "active") })
	t.Run("suspension", func(t *testing.T) { run(t, "suspended") })
}

// courseLockShared holds the course's advisory lock shared, as an enrollment
// or a lesson completion does. It stops the steps that take it exclusively
// (a publish's Promote, an archive's or delete's first step) at their first
// statement, after the request answered 202 (the request itself locks only the
// course row, so a row lock would stop the request instead). A completion or
// an enrollment sent then queues behind the exclusive waiter, so it is decided
// after the step commits. (The SELECT 1 wrapper gives HoldRowLock a row.)
const courseLockShared = `SELECT 1 FROM (SELECT pg_advisory_xact_lock_shared(hashtextextended('course:' || ?::text, 0))) x`

// exclusiveCourseLock is the fragment of the statement a step waits in while
// courseLockShared is held (pg_stat_activity).
const exclusiveCourseLock = "pg_advisory_xact_lock(hashtextextended('course:'"

// TestE2E_R02_LessonCompletedDuringPublish: a lesson completion that arrives
// while a publish that removes or adds lessons is in its Promote step.
//
// Steps:
//  1. Course X, three lessons, live. Student A has completed lesson 1;
//     student B lessons 1 and 2. A new draft removes lesson 3.
//  2. Course Y, two lessons, live. Student C has completed lesson 1. A new
//     draft adds lesson 3.
//  3. For each: the course row is locked, the publish is requested (202) and
//     its Promote step blocks holding the course's exclusive advisory lock; the
//     student's completion (X: A completes the removed lesson 3; Y: C
//     completes lesson 2) is sent and queues behind it. The lock is released.
//
// Assertions:
//   - X: the completion of the removed lesson is decided against the new
//     version: 404, not recorded. B (lessons 1 and 2 done, lesson 3 gone) is
//     completed by the recheck the publish starts: one course_completed and
//     one certificate. A completes lesson 2 afterwards and is completed: one
//     certificate. D (lessons 1 and 2 done) has no user_directory row (the
//     test removed it): the recheck leaves D active, never completed without
//     a certificate. Once the row is back, D is completed without any click
//     (the recheck retries until the name arrives): one course_completed and
//     one certificate.
//   - Y: C's completion of lesson 2 counts against the new version (200,
//     course not completed: lesson 3 is new); C completes lesson 3 and is
//     completed exactly once.
func TestE2E_R02_LessonCompletedDuringPublish(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	a, b, c := s.NewStudentNamed(t, "A"), s.NewStudentNamed(t, "B"), s.NewStudentNamed(t, "C")
	d := s.NewStudentNamed(t, "D")

	x := s.PublishedCourse(t, inst, 3)
	enrA, enrB := s.Enroll(t, a, x), s.Enroll(t, b, x)
	s.CompleteLesson(t, a, enrA, x.LessonKeys[0])
	s.CompleteLesson(t, b, enrB, x.LessonKeys[0])
	s.CompleteLesson(t, b, enrB, x.LessonKeys[1])
	enrD := s.Enroll(t, d, x)
	s.CompleteLesson(t, d, enrD, x.LessonKeys[0])
	s.CompleteLesson(t, d, enrD, x.LessonKeys[1])
	newDraft(t, s, inst, x, "Shorter")
	var draftL3 uuid.UUID
	if err := s.DB().Raw(`SELECT l.id FROM course.lessons l JOIN course.course_versions v ON v.id = l.version_id
		WHERE v.course_id = ? AND v.slot = 'draft' AND l.lesson_key = ?`, x.ID, x.LessonKeys[2]).Row().Scan(&draftL3); err != nil {
		t.Fatalf("the draft's copy of lesson 3: %v", err)
	}
	if code, body, err := harness.Do("DELETE", s.CourseURL+"/api/v1/lessons/"+draftL3.String(), inst.Token, nil); err != nil || code != http.StatusNoContent {
		t.Fatalf("remove lesson 3 from the draft: HTTP %d %s (err %v)", code, body, err)
	}

	y := s.PublishedCourse(t, inst, 2)
	enrC := s.Enroll(t, c, y)
	s.CompleteLesson(t, c, enrC, y.LessonKeys[0])
	dy := newDraft(t, s, inst, y, "Longer")
	addLesson(t, s, inst, dy.Module, 2, "Lesson 3")

	// completeDuringPromote locks the course, starts the publish, waits until
	// Promote blocks, sends the completion, waits until it queues on the
	// course's advisory lock, then lets both go.
	completeDuringPromote := func(course *harness.Course, student *harness.User, enr, key uuid.UUID) harness.CompleteLessonResult {
		t.Helper()
		lock := s.HoldRowLock(t, courseLockShared, course.ID)
		s.StartPublish(t, inst, course)
		s.WaitBlockedOn(t, exclusiveCourseLock, time.Minute)
		done := make(chan harness.CompleteLessonResult, 1)
		go func() {
			r, err := s.TryCompleteLesson(student, enr, key)
			if err != nil {
				r.Code = err.Error()
			}
			done <- r
		}()
		s.WaitBlockedOn(t, "pg_advisory_xact_lock_shared(hashtextextended", time.Minute)
		lock.Release()
		s.WaitPublished(t, inst, course)
		select {
		case r := <-done:
			return r
		case <-time.After(time.Minute):
			t.Fatal("the completion never answered")
		}
		return harness.CompleteLessonResult{}
	}

	t.Run("publish removes the lesson being completed", func(t *testing.T) {
		// Every directory row is in place (the consumers caught up); then D's
		// is removed, standing in for a directory that has not caught up with
		// identity yet (completeIfDone's ErrNameNotKnown).
		s.WaitSettled(t, time.Minute)
		for _, u := range []*harness.User{a, b, d} {
			if n := s.MustCount(t, `SELECT count(*) FROM course.user_directory WHERE user_id = ?`, u.ID); n != 1 {
				t.Errorf("%s has no user_directory row after the consumers caught up", u.Name)
			}
		}
		var dName string
		var dSeq int64
		if err := s.DB().Raw(`SELECT full_name, last_event_seq FROM course.user_directory WHERE user_id = ?`, d.ID).Row().Scan(&dName, &dSeq); err != nil {
			t.Fatalf("D's user_directory row: %v", err)
		}
		if res := s.DB().Exec(`DELETE FROM course.user_directory WHERE user_id = ?`, d.ID); res.Error != nil {
			t.Fatal(res.Error)
		}
		r := completeDuringPromote(x, a, enrA, x.LessonKeys[2])
		if r.HTTP != http.StatusNotFound {
			t.Errorf("completing the removed lesson during the publish: %+v, want 404 (decided against the new version)", r)
		}
		if done, err := s.LessonCompleted(a, enrA, x.LessonKeys[2]); err != nil || done {
			t.Errorf("the removed lesson is recorded as completed (%v, err %v)", done, err)
		}
		s.WaitEnrollment(t, b, enrB, "completed") // the recheck after the removal
		// D's name is not known: the recheck must leave D active (to be
		// completed, with a certificate, by D's next lesson click), never
		// completed without a certificate and without course_completed.
		// (B and D are in the recheck's one batch, so B completed means the
		// batch has run for D too.)
		if st, err := s.EnrollmentStatus(d, enrD); err != nil || st.Status != "active" {
			t.Errorf("D (no directory name) after the recheck: %+v (err %v), want active", st, err)
		}
		if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments e WHERE e.course_id = ? AND e.completed_at IS NOT NULL
			AND NOT EXISTS (SELECT 1 FROM course.certificates c WHERE c.enrollment_id = e.id)`, x.ID); n != 0 {
			t.Errorf("%d enrollments completed without a certificate", n)
		}
		s.CompleteLesson(t, a, enrA, x.LessonKeys[1])
		s.WaitEnrollment(t, a, enrA, "completed")
		s.WaitEventsSent(t, time.Minute)
		for _, u := range []*harness.User{a, b} {
			if n := len(eventsOf(t, s, "progress.course_completed", "student_id", u.ID.String())); n != 1 {
				t.Errorf("%s: %d course_completed events, want 1", u.Name, n)
			}
			if n := s.MustCount(t, `SELECT count(*) FROM course.certificates WHERE student_id = ? AND course_id = ?`, u.ID, x.ID); n != 1 {
				t.Errorf("%s: %d certificates, want 1", u.Name, n)
				var completed, name string
				_ = s.DB().Raw(`SELECT coalesce(completed_at::text, 'null') FROM course.enrollments WHERE student_id = ? AND course_id = ?`, u.ID, x.ID).Row().Scan(&completed)
				_ = s.DB().Raw(`SELECT coalesce((SELECT full_name FROM course.user_directory WHERE user_id = ?), 'missing')`, u.ID).Row().Scan(&name)
				t.Logf("%s: enrollment completed_at %s, user_directory name %q", u.Name, completed, name)
			}
		}

		// How D completes (the recheck retries its passes until the name
		// arrives). D's name arrives (the directory catches up): the recheck's next pass
		// completes D on its own, with no further click, exactly once with
		// one certificate and one course_completed.
		if res := s.DB().Exec(`INSERT INTO course.user_directory (user_id, full_name, last_event_seq) VALUES (?, ?, ?)`, d.ID, dName, dSeq); res.Error != nil {
			t.Fatalf("put D's user_directory row back: %v", res.Error)
		}
		s.WaitEnrollment(t, d, enrD, "completed")
		s.WaitEventsSent(t, time.Minute)
		if n := len(eventsOf(t, s, "progress.course_completed", "student_id", d.ID.String())); n != 1 {
			t.Errorf("D: %d course_completed events, want 1", n)
		}
		if n := s.MustCount(t, `SELECT count(*) FROM course.certificates WHERE student_id = ? AND course_id = ?`, d.ID, x.ID); n != 1 {
			t.Errorf("D: %d certificates, want 1", n)
		}
	})

	t.Run("publish adds a lesson while one is completed", func(t *testing.T) {
		r := completeDuringPromote(y, c, enrC, y.LessonKeys[1])
		if r.HTTP != http.StatusAccepted || r.Status != "recorded" {
			t.Errorf("completing lesson 2 during a publish that adds lesson 3: %+v, want 202 recorded (not the last lesson any more)", r)
		}
		if p, err := s.ReadProgress(c, enrC); err != nil || !p.Has(y.LessonKeys[1]) || p.CourseCompleted {
			t.Errorf("C's progress after lesson 2 of 3: %+v (err %v), want lesson 2 recorded and not completed", p, err)
		}
		st, err := s.EnrollmentStatus(c, enrC)
		if err != nil || st.Status != "active" {
			t.Errorf("C after lesson 2 of 3: %+v (err %v), want active", st, err)
		}
		keys := s.LessonKeys(t, c, enrC)
		if len(keys) != 3 {
			t.Fatalf("the new version has %d lessons, want 3", len(keys))
		}
		s.CompleteAll(t, c, enrC)
		s.WaitEnrollment(t, c, enrC, "completed")
		s.WaitEventsSent(t, time.Minute)
		if n := len(eventsOf(t, s, "progress.course_completed", "student_id", c.ID.String())); n != 1 {
			t.Errorf("C: %d course_completed events, want 1", n)
		}
	})
}

// TestE2E_R03_EnrollDuringArchive: an enrollment that arrives while the
// archive's deciding step holds the course.
//
// Steps: course live, student A enrolled. The course row is locked; the
// archive is requested (202) and its first step blocks holding the course's
// exclusive advisory lock. Student B enrolls: the course is still live, so
// the request answers 202 at once, and the enroll workflow's step queues on
// the course's advisory lock. The lock is released.
//
// Assertions: B's enrollment is rejected (the status read says rejected with
// reason course_unavailable; a 409 course_unavailable at once is accepted
// too, if the archive committed before the request read the course), never
// created; no student_enrolled for B; A is withdrawn by the archive (reason
// archived), once; the archive's claim is cleared.
func TestE2E_R03_EnrollDuringArchive(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	a, b := s.NewStudentNamed(t, "A"), s.NewStudentNamed(t, "B")
	course := s.PublishedCourse(t, inst, 1)
	enrA := s.Enroll(t, a, course)

	lock := s.HoldRowLock(t, courseLockShared, course.ID)
	if code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/courses/"+course.ID.String()+"/archive", inst.Token, nil); err != nil || code != http.StatusAccepted {
		t.Fatalf("archive: HTTP %d %s (err %v), want 202", code, body, err)
	}
	s.WaitBlockedOn(t, exclusiveCourseLock, time.Minute)
	got := make(chan harness.EnrollResult, 1)
	go func() {
		r, err := s.TryEnroll(b, course, "")
		if err != nil {
			r.Code = err.Error()
		}
		got <- r
	}()
	s.WaitBlockedOn(t, "pg_advisory_xact_lock_shared(hashtextextended", time.Minute)
	lock.Release()

	var r harness.EnrollResult
	select {
	case r = <-got:
	case <-time.After(3 * time.Minute):
		t.Fatal("the enrollment during the archive never got a final answer")
	}
	if !r.Rejected("course_unavailable") && (r.HTTP != http.StatusConflict || r.Code != "course_unavailable") {
		t.Errorf("enroll during the archive: %+v, want 202 then rejected course_unavailable", r)
	}
	s.WaitEnrollment(t, a, enrA, "withdrawn")
	harness.Eventually(t, time.Minute, "the archive's claim to clear", func() error {
		if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ? AND lifecycle_workflow_id IS NULL AND archived_at IS NOT NULL`, course.ID); n != 1 {
			return harness.Errf("still claimed or not archived")
		}
		return nil
	})
	s.WaitSettled(t, time.Minute)
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE student_id = ?`, b.ID); n != 0 {
		t.Errorf("B has %d enrollment rows, want 0", n)
	}
	if n := len(eventsOf(t, s, "enrollment.student_enrolled", "student_id", b.ID.String())); n != 0 {
		t.Errorf("%d student_enrolled events for B, want 0", n)
	}
	w := eventsOf(t, s, "enrollment.student_withdrawn", "student_id", a.ID.String())
	if len(w) != 1 || w[0].Payload["reason"] != "archived" {
		t.Errorf("A's withdrawals: %+v, want one with reason archived", w)
	}
}

// TestE2E_R04_ArchiveUnarchiveArchive checks analytics after each step of
// archive, unarchive, archive again.
//
// Assertions (after each step and WaitSettled):
//   - archive 1: the platform's published-course count drops by one, the
//     course leaves popular-courses, its stats count A withdrawn and none
//     active; the outline is 404.
//   - unarchive (202, then the owner view reads archived false): the count is
//     back, the outline is 200 again, A stays withdrawn; B enrolls (202, then
//     active) and the course is in popular-courses.
//   - archive 2: the count drops again, B is withdrawn, the stats say two
//     withdrawn, none active; two course_archived and one course_unarchived
//     events; each student has exactly one withdrawal.
//   - A second archive of an archived course is refused (409), as is an
//     unarchive of a live one.
func TestE2E_R04_ArchiveUnarchiveArchive(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	admin := s.Login(t, s.AdminEmail())
	inst := s.NewInstructor(t)
	a, b := s.NewStudentNamed(t, "A"), s.NewStudentNamed(t, "B")
	course := s.PublishedCourse(t, inst, 1)
	other := s.PublishedCourse(t, inst, 1) // keeps popular-courses non-empty
	s.Enroll(t, a, course)
	s.Enroll(t, b, other)
	s.WaitSettled(t, time.Minute)
	base := s.PlatformStats(t, admin).TotalCoursesPublished

	popular := func() bool {
		for _, p := range s.PopularCourses(t, admin) {
			if p.CourseID == course.ID.String() {
				return true
			}
		}
		return false
	}
	check := func(step string, published int64, active, withdrawn int64, inPopular bool) {
		t.Helper()
		s.WaitSettled(t, time.Minute)
		harness.Eventually(t, time.Minute, step+": analytics", func() error {
			if p := s.PlatformStats(t, admin); p.TotalCoursesPublished != published {
				return harness.Errf("published courses %d, want %d", p.TotalCoursesPublished, published)
			}
			cs := s.CourseStatsFor(t, admin, course)
			if cs.ActiveEnrollments != active || cs.Withdrawn != withdrawn {
				return harness.Errf("course stats %+v, want active %d withdrawn %d", cs, active, withdrawn)
			}
			if popular() != inPopular {
				return harness.Errf("in popular-courses %v, want %v", !inPopular, inPopular)
			}
			return nil
		})
	}
	// 202, then GET /courses/{id} (the Location) turns course.archived false.
	unarchive := func() {
		t.Helper()
		s.Unarchive(t, inst, course)
	}
	waitClaimCleared := func() {
		t.Helper()
		harness.Eventually(t, time.Minute, "the lifecycle claim to clear", func() error {
			if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ? AND lifecycle_workflow_id IS NULL`, course.ID); n != 1 {
				return harness.Errf("still claimed")
			}
			return nil
		})
	}

	s.Archive(t, inst, course)
	waitClaimCleared()
	check("archive 1", base-1, 0, 1, false)
	if code, body, _ := harness.Do("POST", s.CourseURL+"/api/v1/courses/"+course.ID.String()+"/archive", inst.Token, nil); code != http.StatusConflict {
		t.Errorf("archive of an archived course: HTTP %d %s, want 409", code, body)
	}

	unarchive()
	if code, _, _ := harness.Do("GET", s.CourseURL+"/api/v1/courses/"+course.Slug, "", nil); code != http.StatusOK {
		t.Errorf("outline after the unarchive: %d, want 200", code)
	}
	if code, body, _ := harness.Do("POST", s.CourseURL+"/api/v1/courses/"+course.ID.String()+"/unarchive", inst.Token, nil); code != http.StatusConflict {
		t.Errorf("unarchive of a live course: HTTP %d %s, want 409", code, body)
	}
	s.Enroll(t, b, course)
	check("unarchive", base, 1, 1, true)

	s.Archive(t, inst, course)
	waitClaimCleared()
	check("archive 2", base-1, 0, 2, false)

	// The analytics and audit read surface around the archived course: date
	// ranges, limits, malformed ids, a reader who may not see the course.
	ap := api{t}
	AN := s.AnalyticsURL + "/api/v1/analytics"
	today := time.Now().UTC().Format("2006-01-02")
	ap.call("daily in a date range", "GET", AN+"/courses/"+course.ID.String()+"/daily-enrollments?from=2026-01-01&to="+today, admin.Token, nil, 200, "")
	ap.call("daily with a bad date", "GET", AN+"/courses/"+course.ID.String()+"/daily-enrollments?from=yesterday", admin.Token, nil, 400, "")
	ap.call("daily with a bad end date", "GET", AN+"/courses/"+course.ID.String()+"/daily-enrollments?to=2026-13-01", admin.Token, nil, 400, "")
	ap.call("popular with a limit", "GET", AN+"/popular-courses?limit=5", admin.Token, nil, 200, "")
	ap.call("popular with limit 0", "GET", AN+"/popular-courses?limit=0", admin.Token, nil, 400, "")
	ap.call("popular with a word for a limit", "GET", AN+"/popular-courses?limit=many", admin.Token, nil, 400, "")
	ap.call("course stats with a malformed id", "GET", AN+"/courses/x", admin.Token, nil, 400, "")
	ap.call("course stats of an unknown course for an admin", "GET", AN+"/courses/"+uuid.NewString(), admin.Token, nil, 404, "")
	ap.call("course stats of an unknown course for an instructor", "GET", AN+"/courses/"+uuid.NewString(), inst.Token, nil, 404, "")
	ap.call("course stats for a student", "GET", AN+"/courses/"+course.ID.String(), a.Token, nil, 404, "")
	ap.call("course stats for the owner", "GET", AN+"/courses/"+course.ID.String(), inst.Token, nil, 200, "")
	ap.call("issues for an instructor", "GET", AN+"/issues", inst.Token, nil, 403, "")
	AL := s.AuditURL + "/api/v1/admin/audit-log"
	ap.call("audit log from a date", "GET", AL+"?from=2026-01-01", admin.Token, nil, 200, "")
	ap.call("audit log from a time", "GET", AL+"?from="+url.QueryEscape(time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)), admin.Token, nil, 200, "")
	ap.call("audit log with a bad date", "GET", AL+"?from=last-week", admin.Token, nil, 400, "")

	s.WaitEventsSent(t, time.Minute)
	if n := len(eventsOf(t, s, "course.course_archived", "course_id", course.ID.String())); n != 2 {
		t.Errorf("%d course_archived events, want 2", n)
	}
	if n := len(eventsOf(t, s, "course.course_unarchived", "course_id", course.ID.String())); n != 1 {
		t.Errorf("%d course_unarchived events, want 1", n)
	}
	for _, u := range []*harness.User{a, b} {
		var n int
		for _, e := range eventsOf(t, s, "enrollment.student_withdrawn", "student_id", u.ID.String()) {
			if e.Payload["course_id"] == course.ID.String() {
				n++
			}
		}
		if n != 1 {
			t.Errorf("%s: %d withdrawals from the course, want 1", u.Name, n)
		}
	}
}

// killCourseFlow kills, with kill -9, both processes a course flow runs in:
// the orchestrator (the workflow and its activity attempt) and course-api (the
// step's transaction, aborted with its connection), then starts them again.
func killCourseFlow(t *testing.T, s *harness.Stack, release func()) {
	t.Helper()
	s.Kill(harness.OrchestratorWorker)
	s.Kill(harness.CourseAPI)
	release()
	s.WaitNoBlockedBackends(t, time.Minute)
	s.Start(t, harness.CourseAPI)
	s.Start(t, harness.OrchestratorWorker)
}

// TestE2E_R05_FlowsStoppedHalfway: a publish, an archive and a delete each
// stopped in the middle by the death of the processes running it.
//
// Steps (each subtest): the flow is started through the API (202) and stopped
// at a known statement by a row lock the test holds: the publish in Promote
// (course row), the archive and the delete in the withdraw batch after their
// deciding step committed (an enrollment row). Then the orchestrator and
// course-api are killed (kill -9), the lock is released (the step's
// transaction is rolled back with its connection), and both start again.
//
// Assertions: each flow finishes without a second request (Temporal retries
// the lost activity on the restarted processes) and happened once: the publish
// is live with the new content and one course_published for this version; the
// archive withdrew each student once and emitted one course_archived, and its
// claim is cleared; the delete removed the course, its enrollments and its
// analytics mirror row, with one course_archived, one course_deleted and one
// withdrawal per student.
func TestE2E_R05_FlowsStoppedHalfway(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	admin := s.Login(t, s.AdminEmail())
	inst := s.NewInstructor(t)
	students := []*harness.User{s.NewStudentNamed(t, "A"), s.NewStudentNamed(t, "B")}

	t.Run("publish", func(t *testing.T) {
		c := s.PublishedCourse(t, inst, 1)
		d := newDraft(t, s, inst, c, "Halfway")
		addLesson(t, s, inst, d.Module, 1, "Lesson 2")
		lock := s.HoldRowLock(t, courseLockShared, c.ID)
		s.StartPublish(t, inst, c)
		s.WaitBlockedOn(t, exclusiveCourseLock, time.Minute)
		killCourseFlow(t, s, lock.Release)
		harness.Eventually(t, 3*time.Minute, "the publish to go live", func() error {
			if st := s.PublishState(t, inst, c); st != "live" {
				return harness.Errf("publish-status %q", st)
			}
			return nil
		})
		live, err := fetchLive(s.CourseURL, c.Slug)
		if err != nil || live.Lessons != 2 || !strings.HasSuffix(live.Title, "Halfway") {
			t.Errorf("live version %v (err %v), want the new title and 2 lessons", live, err)
		}
		// publish-status turns live at Promote's commit; the workflow hands the
		// event off just after, so wait for it, then check nothing more comes.
		harness.Eventually(t, time.Minute, "the new version's course_published", func() error {
			if n := len(eventsOf(t, s, "course.course_published", "course_id", c.ID.String())); n < 2 {
				return harness.Errf("%d course_published events", n)
			}
			return nil
		})
		s.WaitEventsSent(t, time.Minute)
		if n := len(eventsOf(t, s, "course.course_published", "course_id", c.ID.String())); n != 2 {
			t.Errorf("%d course_published events, want 2 (version 1 and this one)", n)
		}
		if n := s.MustCount(t, `SELECT count(*) FROM course.course_versions WHERE course_id = ? AND workflow_id IS NOT NULL`, c.ID); n != 0 {
			t.Errorf("%d versions still claimed by a publish run, want 0", n)
		}
	})

	lifecycle := func(t *testing.T, del bool) {
		c := s.PublishedCourse(t, inst, 1)
		var enrs []uuid.UUID
		for _, u := range students {
			enrs = append(enrs, s.Enroll(t, u, c))
		}
		sort.Slice(enrs, func(i, j int) bool { return enrs[i].String() < enrs[j].String() })
		lock := s.HoldRowLock(t, `SELECT 1 FROM course.enrollments WHERE id = ? FOR UPDATE`, enrs[0])
		method, path := "POST", "/archive"
		if del {
			method, path = "DELETE", ""
		}
		if code, body, err := harness.Do(method, s.CourseURL+"/api/v1/courses/"+c.ID.String()+path, inst.Token, nil); err != nil || code != http.StatusAccepted {
			t.Fatalf("%s course: HTTP %d %s (err %v), want 202", method, code, body, err)
		}
		s.WaitBlockedOn(t, "FROM enrollments WHERE id", time.Minute)
		if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ? AND archived_at IS NOT NULL`, c.ID); n != 1 {
			t.Fatalf("the deciding step has not committed (course not archived) when the batch blocks")
		}
		killCourseFlow(t, s, lock.Release)
		harness.Eventually(t, 4*time.Minute, "the flow to finish", func() error {
			if del {
				if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ?`, c.ID); n != 0 {
					return harness.Errf("course row still there")
				}
				return nil
			}
			if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ? AND lifecycle_workflow_id IS NULL`, c.ID); n != 1 {
				return harness.Errf("still claimed")
			}
			return nil
		})
		s.WaitSettled(t, 2*time.Minute)
		if n := len(eventsOf(t, s, "course.course_archived", "course_id", c.ID.String())); n != 1 {
			t.Errorf("%d course_archived events, want 1", n)
		}
		reason := "archived"
		if del {
			reason = "deleted"
			if n := len(eventsOf(t, s, "course.course_deleted", "course_id", c.ID.String())); n != 1 {
				t.Errorf("%d course_deleted events, want 1", n)
			}
			if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, c.ID); n != 0 {
				t.Errorf("%d enrollments of the deleted course left", n)
			}
			harness.Eventually(t, time.Minute, "analytics to forget the course", func() error {
				if n := s.MustCount(t, `SELECT count(*) FROM analytics.enrollment_mirror WHERE course_id = ?`, c.ID); n != 0 {
					return harness.Errf("%d mirrored enrollments left", n)
				}
				return nil
			})
		} else {
			cs := s.CourseStatsFor(t, admin, c)
			if cs.Withdrawn != int64(len(students)) || cs.ActiveEnrollments != 0 {
				t.Errorf("course stats after the archive %+v, want %d withdrawn", cs, len(students))
			}
		}
		for _, u := range students {
			var n int
			for _, e := range eventsOf(t, s, "enrollment.student_withdrawn", "student_id", u.ID.String()) {
				if e.Payload["course_id"] == c.ID.String() {
					n++
					if e.Payload["reason"] != reason {
						t.Errorf("%s withdrawn with reason %v, want %s", u.Name, e.Payload["reason"], reason)
					}
				}
			}
			if n != 1 {
				t.Errorf("%s: %d withdrawals, want 1", u.Name, n)
			}
		}
	}
	t.Run("archive", func(t *testing.T) { lifecycle(t, false) })
	t.Run("delete", func(t *testing.T) { lifecycle(t, true) })
}

// TestE2E_R06_AuthRedisFailoverAfterSuspension: a suspension needs the auth
// Redis standby's confirmation (WAIT 1), and after it the primary dies and the
// standby takes over.
//
// Steps: the stack runs with an auth Redis primary and standby (behind a proxy
// standing in for the failover address) and AUTH_REDIS_WAIT_REPLICAS=1. A
// student S and a bystander student P log in.
//  1. No confirmation: the standby is frozen (docker pause), so WAIT 1 times
//     out. The admin suspends S. Then the standby is unpaused.
//  2. Failover: the admin suspends S (202, then the role change's status read
//     says completed; or 200 if the first request's workflow finished it after
//     the unpause); as soon as it is done, the primary is killed, the standby
//     promoted and the proxy moved to it.
//
// Assertions:
//   - 1 proves WAIT 1: with no standby acknowledging, the PATCH answers 202
//     but its status read never says completed, and nothing commits: S is
//     still active in the database and S's password still logs in (200).
//   - 2 proves a committed suspension survives the loss of the primary: S's
//     token is refused everywhere (course-api, analytics-api, identity-api:
//     401), S's refresh is refused (401 or 503) and login is 401, and S cannot
//     enroll. P's session survived the failover: P's token still works on
//     every API and P's refresh succeeds. (On its own, 2 does not show the
//     wait: the standby would usually have replicated the delete anyway; 1
//     does.)
func TestE2E_R06_AuthRedisFailoverAfterSuspension(t *testing.T) {
	pair := harness.StartAuthRedisPair(t)
	s := harness.Start(t, harness.Options{AuthRedisAddr: pair.Addr})
	inst := s.NewInstructor(t)
	course := s.PublishedCourse(t, inst, 1)
	victim, bystander := s.NewStudentNamed(t, "Suspended"), s.NewStudentNamed(t, "Bystander")
	adminToken := s.AdminToken(t)

	// 1. The standby confirms nothing: the suspension must be refused.
	unpause := pair.PauseStandby(t)
	// The PATCH answers 202 at once; the workflow's step cannot get its WAIT 1
	// confirmed, so its status read must never say completed while the standby
	// is paused (pending while it retries, or rejected/failed).
	res, err := s.StartRoleChange(adminToken, victim.ID, "student", "suspended")
	if err != nil {
		t.Fatalf("suspend with the standby paused: %v", err)
	}
	if loc, err := harness.Accepted(res); err != nil {
		t.Errorf("suspend with the standby paused: %v, want 202", err)
	} else {
		harness.Never(t, 10*time.Second, "the suspension to stay unconfirmed while the standby is paused", func() error {
			code, raw, err := harness.Do("GET", s.IdentityURL+loc, adminToken, nil)
			if err != nil || code != http.StatusOK {
				return harness.Errf("status read HTTP %d %s (err %v)", code, raw, err)
			}
			var v harness.RoleChangeStatus
			_ = json.Unmarshal(raw, &v)
			if v.Status == "completed" {
				return harness.Errf("the role change reads completed with no standby acknowledging: %s", raw)
			}
			return nil
		})
	}
	var st string
	if err := s.DB().Raw(`SELECT status FROM identity.users WHERE id = ?`, victim.ID).Row().Scan(&st); err != nil || st != "active" {
		t.Errorf("S with the standby paused: status %q (err %v), want active (nothing committed)", st, err)
	}
	// The step deleted S's entry on the primary before its WAIT (a missing
	// entry refuses, never grants), so S's old token proves nothing here; a
	// password login checks the database and writes a fresh entry.
	if c, _ := loginRaw(s, victim.Email); c != http.StatusOK {
		t.Errorf("S's login with the standby paused (not suspended): %d, want 200", c)
	}
	unpause()

	// 2. A confirmed suspension, then the primary dies.
	changeRole(t, s, adminToken, victim.ID, "student", "suspended")
	pair.Failover(t)

	reads := map[string]string{
		"identity GET /me":               s.IdentityURL + "/api/v1/me",
		"course GET /enrollments":        s.CourseURL + "/api/v1/enrollments",
		"analytics GET /platform":        s.AnalyticsURL + "/api/v1/analytics/platform",
		"course GET /certificates":       s.CourseURL + "/api/v1/certificates",
		"analytics GET /popular-courses": s.AnalyticsURL + "/api/v1/analytics/popular-courses",
	}
	// The APIs reconnect to the promoted standby; until then a read may fail
	// with 503, which is not a pass for either user.
	harness.Eventually(t, time.Minute, "every API to answer through the promoted standby", func() error {
		for name, url := range reads {
			if c, _, err := harness.Do("GET", url, bystander.Token, nil); err != nil || c != http.StatusOK {
				return harness.Errf("bystander %s: %d (err %v)", name, c, err)
			}
		}
		return nil
	})
	for name, url := range reads {
		if c, body, _ := harness.Do("GET", url, victim.Token, nil); c != http.StatusUnauthorized {
			t.Errorf("suspended user %s after the failover: %d %s, want 401", name, c, body)
		}
	}
	if r, err := enrollRaw(s, victim, course, enrollKey()); err != nil || r.Status != http.StatusUnauthorized {
		t.Errorf("suspended user enrolls after the failover: %+v (err %v), want 401", r, err)
	}
	// The refresh finds the user suspended and ends the session, which deletes
	// its entries and waits for a standby; the promoted standby has none yet,
	// so the delete is unconfirmed and the answer is 503 (nothing issued, the
	// session kept until a standby confirms). Either answer refuses the user.
	if c, tk, body := refreshRaw(s, victim.RefreshToken); (c != http.StatusUnauthorized && c != http.StatusServiceUnavailable) || tk.Access != "" {
		t.Errorf("suspended user's refresh after the failover: %d %s, want 401 or 503 and no token", c, body)
	}
	if c, _ := loginRaw(s, victim.Email); c != http.StatusUnauthorized {
		t.Errorf("suspended user's login after the failover: %d, want 401", c)
	}
	c, next, body := refreshRaw(s, bystander.RefreshToken)
	if c != http.StatusOK {
		t.Fatalf("bystander refresh after the failover: %d %s, want 200", c, body)
	}
	bystander.Token = next.Access
	s.Enroll(t, bystander, course)
}

// TestE2E_R07_FullCourseRejectsQuickly: a full course refuses quickly.
//
// Steps: a course with a seat limit of 1 is filled; then 15 students ask for
// the seat at the same time, and once more one after the other. Each request
// answers 202 at once and its status read (the Location) is polled.
//
// Assertions: every request is answered 202 and its status read ends
// rejected with reason course_full (the seats are counted under the course
// lock); the wall-clock bounds are loose (each burst request decided under
// 15 s, the median one-by-one request decided under 3 s) so a slow CI machine
// does not fail them, while still catching a decision that is grossly slow;
// the course still has one active enrollment and one student_enrolled.
func TestE2E_R07_FullCourseRejectsQuickly(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	course := s.NewCourse(t, inst, 1, 1)
	s.StartPublish(t, inst, course)
	s.WaitPublished(t, inst, course)
	first := s.NewStudent(t)
	s.Enroll(t, first, course)
	others := s.NewStudents(t, 15, 4)

	type answer struct {
		r    harness.EnrollResult
		err  error
		took time.Duration
	}
	ask := func(u *harness.User) answer {
		began := time.Now()
		r, err := s.TryEnroll(u, course, "")
		return answer{r, err, time.Since(began)}
	}
	var mu sync.Mutex
	var burst []answer
	var wg sync.WaitGroup
	for _, u := range others {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a := ask(u)
			mu.Lock()
			burst = append(burst, a)
			mu.Unlock()
		}()
	}
	wg.Wait()
	// Generous wall-clock bounds: the outcome (202, then rejected course_full)
	// is the real assertion; the times only catch a decision that is grossly
	// slow, not a busy test machine.
	const burstBound, medianBound = 15 * time.Second, 3 * time.Second
	for _, a := range burst {
		if a.err != nil || !a.r.Rejected("course_full") || a.took >= burstBound {
			t.Errorf("burst request %+v (err %v) decided after %s, want 202 then rejected course_full within %s", a.r, a.err, a.took, burstBound)
		}
	}
	var serial []time.Duration
	for _, u := range others {
		a := ask(u)
		if a.err != nil || !a.r.Rejected("course_full") {
			t.Errorf("one-by-one request %+v (err %v), want 202 then rejected course_full", a.r, a.err)
		}
		serial = append(serial, a.took)
	}
	sort.Slice(serial, func(i, j int) bool { return serial[i] < serial[j] })
	if med := serial[len(serial)/2]; med >= medianBound {
		t.Errorf("median one-by-one rejection took %s, want under %s (all: %v)", med, medianBound, serial)
	}
	if n := activeEnrollments(t, s, course.ID); n != 1 {
		t.Errorf("%d active enrollments, want 1", n)
	}
	s.WaitEventsSent(t, time.Minute)
	if n := len(eventsOf(t, s, "enrollment.student_enrolled", "course_id", course.ID.String())); n != 1 {
		t.Errorf("%d student_enrolled events, want 1", n)
	}
}
