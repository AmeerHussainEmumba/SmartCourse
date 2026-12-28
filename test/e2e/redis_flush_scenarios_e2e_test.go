//go:build e2e

package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// TestE2E_E10_RedisFlushWithNewServices is E10, matrix row E10 (Phase 3).
//
// The existing test TestE2E_RedisFlush_EntriesComeBackThroughIdentityOnly
// (redis_flush_e2e_test.go) stays as it is and keeps running.
// This scenario re-runs its steps against the ten real binaries with the Week
// 3 pipeline (Kafka, consumers, Asynq, Temporal) running over the same Redis.
//
// Steps:
//  1. Stack as E01. An instructor and a second admin are promoted through the
//     admin API; the bootstrap admin is the one the identity-admin CLI
//     created. The course of step 2 is published by a second instructor, who
//     is never demoted (step 5's demotion archives the demoted instructor's
//     live courses, DR-036).
//  2. A background client enrolls a dozen students in a course the whole time,
//     and one student completes a lesson, so consumers and Asynq are active
//     across the flushes; its status codes (and those of every request below)
//     are collected: none may be a 5xx. Each enroll answers 202 and the
//     client polls its Location (GET /enrollments/{id}) until it is decided.
//     The client refreshes on 401 auth_entry_missing, and on a status read of
//     rejected not_authorized (a flush between the request and the enroll's
//     deciding step) also retries with a new key.
//  3. FLUSHALL. The pre-flush instructor token is refused with 401
//     auth_entry_missing on a course write (never a 5xx, never accepted); the
//     second admin's token on audit-api is refused the same way; the
//     analytics read and the public routes keep working.
//  4. Log in again: both tokens work (course write 201, worker admin 200) and
//     the entries are written again. FLUSHALL again, refresh instead of
//     login: the new access token works.
//  5. Demote the instructor (202, then the role change reads completed), FLUSHALL, log the demoted user in: the old
//     instructor token stays refused, the demoted user's own token is 403.
//  6. Demote the bootstrap admin, then FLUSHALL without any
//     login: the old admin token must still be refused by the worker admin
//     API (revocation survives a flush).
//  7. The rate limit on the public certificate verification route is exhausted
//     (429), FLUSHALL, and the route answers 404 again (the state is gone, the
//     answer is not a 5xx). An Idempotency-Key replay after the flush is a 202
//     naming the same id or a clean 4xx, not a 5xx.
//
// Assertions beyond the existing test's:
//   - The worker process did not exit; a student who enrolls after the flushes
//     gets their delivery mail (the Asynq server recovered its queues), and the
//     scheduled jobs still tick.
//   - No event is lost or applied twice across the flushes: course.enrollments
//     rows, analytics course stats, the archive and the mails all equal the
//     number of enrollments made.
func TestE2E_E10_RedisFlushWithNewServices(t *testing.T) {
	s := harness.Start(t, harness.Options{WorkerEnv: map[string]string{
		"JOBS_PENDING_USERS_INTERVAL": "1m", // identity-worker's per-minute jobs
	}})
	ctx := context.Background()
	flush := func() {
		t.Helper()
		if err := s.Env.RDB.FlushAll(ctx).Err(); err != nil {
			t.Fatal(err)
		}
	}

	var obs statusLog
	call := func(method, url, token string, body any, headers map[string]string) *harness.Response {
		t.Helper()
		resp, err := harness.DoFull(method, url, token, body, headers)
		if err != nil {
			t.Fatalf("%s %s: %v", method, url, err)
		}
		obs.add(method+" "+url, resp.Status)
		return resp
	}
	// stale: a token whose authorization entries are gone (a flush) or whose
	// user may no longer act: refused 401 auth_entry_missing.
	stale := func(resp *harness.Response) bool {
		return resp.Status == 401 && resp.ErrorCode() == "auth_entry_missing"
	}

	inst := s.NewInstructor(t)
	admin2 := promoted(t, s, "admin")
	bootstrap := s.Login(t, s.AdminEmail())
	// The background traffic's course belongs to another instructor: step 5
	// demotes inst, and a demotion archives the demoted instructor's live
	// courses (DR-036), which would withdraw these students.
	owner := s.NewInstructor(t)
	course := s.PublishedCourse(t, owner, 1)
	students := s.NewStudents(t, 14, 7)
	s.WaitSettled(t, time.Minute)

	createCourse := func(token string) *harness.Response {
		return call("POST", s.CourseURL+"/api/v1/courses", token, map[string]any{
			"title": "E10 Course " + uuid.NewString()[:10], "description": "flush", "level": "beginner",
			"category_id": harness.EngineeringCategory, "enrollment_limit": 10,
		}, map[string]string{"Idempotency-Key": uuid.NewString()})
	}
	workerAdmin := func(token string) *harness.Response {
		return call("GET", s.AuditURL+"/api/v1/admin/failed-events", token, nil, nil)
	}
	if r := createCourse(inst.Token); r.Status != 201 {
		t.Fatalf("instructor creates a course before any flush: HTTP %d %s", r.Status, r.Body)
	}
	if r := workerAdmin(admin2.Token); r.Status != 200 {
		t.Fatalf("second admin on the audit-api failed-events API before any flush: HTTP %d %s", r.Status, r.Body)
	}
	if n, err := s.Env.RDB.Exists(ctx, auth.UserKey(inst.ID)).Result(); err != nil || n != 1 {
		t.Fatalf("the instructor's authorization entry before the flush: exists=%d (err %v), want 1", n, err)
	}

	// Step 2: traffic that spans the flushes. students[0..11] enroll one after
	// the other; students[12] completes a lesson; students[13] enrolls last.
	var bg sync.WaitGroup
	var enrolled sync.Map // email -> struct{}
	var created sync.Map  // enrollment id -> the student, for every background enrollment that reads active
	stopBG := make(chan struct{})
	bg.Add(1)
	go func() {
		defer bg.Done()
		for _, u := range students[:12] {
			select {
			case <-stopBG:
				return
			case <-time.After(250 * time.Millisecond):
			}
			key := "e10-" + u.ID.String()
			enroll := func() (*harness.Response, error) {
				return harness.DoFull("POST", s.CourseURL+"/api/v1/enrollments", u.Token,
					map[string]string{"course_id": course.ID.String()}, map[string]string{"Idempotency-Key": key})
			}
			// refresh gets new tokens, as a real client does on auth_entry_missing.
			refresh := func() bool {
				code, raw, rerr := harness.Do("POST", s.IdentityURL+"/api/v1/auth/refresh", "", map[string]string{"refresh_token": u.RefreshToken})
				var tok struct {
					AccessToken  string `json:"access_token"`
					RefreshToken string `json:"refresh_token"`
				}
				if rerr != nil || code != http.StatusOK || json.Unmarshal(raw, &tok) != nil {
					obs.add(fmt.Sprintf("background refresh answered %d %s (err %v)", code, raw, rerr), 598)
					return false
				}
				u.Token, u.RefreshToken = tok.AccessToken, tok.RefreshToken
				return true
			}
			// settle polls the 202's status read (GET /enrollments/{id}) until
			// the enroll is decided, refreshing when a flush removed the
			// entries mid-poll.
			settle := func(id uuid.UUID) (harness.EnrollmentStatus, error) {
				var last harness.EnrollmentStatus
				err := harness.WaitFor(harness.StatusTimeout, func() error {
					st, err := s.EnrollmentStatus(u, id)
					if err != nil {
						return err
					}
					last = st
					if st.HTTP == http.StatusUnauthorized && st.Code == "auth_entry_missing" {
						obs.add("GET /enrollments/{id} (entries flushed, refresh)", st.HTTP)
						refresh()
						return harness.Errf("refreshed")
					}
					obs.add("GET /enrollments/{id}", st.HTTP)
					if st.HTTP == http.StatusOK && st.Status != "pending" {
						return nil
					}
					return harness.Errf("HTTP %d status %q", st.HTTP, st.Status)
				})
				return last, err
			}
		attempts:
			for attempt := 0; attempt < 4; attempt++ {
				resp, err := enroll()
				if err != nil {
					obs.add("background enroll error: "+err.Error(), 599)
					break
				}
				obs.add("POST /enrollments", resp.Status)
				switch {
				case resp.Status == http.StatusUnauthorized && resp.ErrorCode() == "auth_entry_missing":
					// A flush removed the entries before the request: refresh
					// and retry with the same key.
					if !refresh() {
						break attempts
					}
					continue
				case resp.Status != http.StatusAccepted:
					obs.add(fmt.Sprintf("background enroll answered %d %s", resp.Status, resp.Body), 598)
					break attempts
				}
				var body struct {
					ID string `json:"id"`
				}
				id, perr := uuid.Nil, json.Unmarshal(resp.Body, &body)
				if perr == nil {
					id, perr = uuid.Parse(body.ID)
				}
				if perr != nil {
					obs.add(fmt.Sprintf("background enroll's 202 body %s: %v", resp.Body, perr), 598)
					break
				}
				st, err := settle(id)
				switch {
				case err == nil && st.Status == "active":
					enrolled.Store(u.Email, struct{}{})
					created.Store(id, u)
					break attempts
				case err == nil && st.Status == "rejected" && st.Reason == "not_authorized":
					// A flush landed between the request and the enroll's
					// deciding step, which re-reads the entry and finds none:
					// an accepted rejection (fail closed on a missing entry),
					// and the key keeps it. Refresh and retry with a new key.
					obs.add("POST /enrollments (entry flushed mid-flow, rejected not_authorized, new key)", 409)
					key = fmt.Sprintf("e10-%s-%d", u.ID, attempt+1)
					if !refresh() {
						break attempts
					}
				default:
					obs.add(fmt.Sprintf("background enroll ended %+v (err %v)", st, err), 598)
					break attempts
				}
			}
		}
	}()

	completer := students[12]
	completerEnrollment := s.Enroll(t, completer, course)
	enrolled.Store(completer.Email, struct{}{})
	keys := s.LessonKeys(t, completer, completerEnrollment)

	// Step 3: the flush.
	flush()
	if n, _ := s.Env.RDB.Exists(ctx, auth.UserKey(inst.ID)).Result(); n != 0 {
		t.Fatal("precondition: the cached version should be gone after the flush")
	}
	if r := createCourse(inst.Token); !stale(r) {
		t.Fatalf("after a flush the pre-flush instructor token must be refused as auth_entry_missing on a course write: HTTP %d %s", r.Status, r.Body)
	}
	if r := workerAdmin(admin2.Token); !stale(r) {
		t.Fatalf("after a flush the pre-flush admin token must be refused as auth_entry_missing by the audit-api failed-events API: HTTP %d %s", r.Status, r.Body)
	}
	if r := call("GET", s.AnalyticsURL+"/api/v1/analytics/platform", inst.Token, nil, nil); !stale(r) {
		t.Errorf("analytics platform read with the pre-flush token after the flush: HTTP %d %s, want 401 auth_entry_missing like every protected route", r.Status, r.Body)
	}
	if r := call("GET", s.IdentityURL+"/api/v1/me", inst.Token, nil, nil); r.Status != 200 {
		t.Errorf("identity /me with the pre-flush token after the flush: HTTP %d %s, want 200 (identity-api reads its own Postgres)", r.Status, r.Body)
	}
	if r := call("GET", s.CourseURL+"/api/v1/courses", "", nil, nil); r.Status != 200 {
		t.Errorf("public catalogue after the flush: HTTP %d, want 200", r.Status)
	}
	// Every signed-in call is refused until the client refreshes: the student
	// logs in again (the entries are written) and progress continues.
	completer = s.Login(t, completer.Email)
	s.CompleteLesson(t, completer, completerEnrollment, keys[0])

	// Step 4: logging in again restores access; so does a refresh.
	inst = s.Login(t, inst.Email)
	admin2 = s.Login(t, admin2.Email)
	if n, err := s.Env.RDB.Exists(ctx, auth.UserKey(inst.ID)).Result(); err != nil || n != 1 {
		t.Errorf("login after the flush should write the authorization entry again (exists=%d, err %v)", n, err)
	}
	if r := createCourse(inst.Token); r.Status != 201 {
		t.Errorf("instructor after a re-login: HTTP %d %s, want 201", r.Status, r.Body)
	}
	if r := workerAdmin(admin2.Token); r.Status != 200 {
		t.Errorf("worker admin API after the admin's re-login: HTTP %d %s, want 200", r.Status, r.Body)
	}
	flush()
	refreshed := call("POST", s.IdentityURL+"/api/v1/auth/refresh", "", map[string]string{"refresh_token": inst.RefreshToken}, nil)
	if refreshed.Status != 200 {
		t.Fatalf("refresh after the flush: HTTP %d %s", refreshed.Status, refreshed.Body)
	}
	var rt struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(refreshed.Body, &rt); err != nil {
		t.Fatal(err)
	}
	if r := createCourse(rt.AccessToken); r.Status != 201 {
		t.Errorf("instructor after a refresh: HTTP %d %s, want 201", r.Status, r.Body)
	}

	// Step 5: demotion survives a flush.
	if r := s.ChangeRole(t, admin2.Token, inst.ID, "student", "active"); r.HTTP != http.StatusAccepted {
		t.Fatalf("demote the instructor: %+v, want 202 then completed", r)
	}
	flush()
	demoted := s.Login(t, inst.Email)
	if r := createCourse(rt.AccessToken); !stale(r) {
		t.Errorf("the old instructor token must stay refused after a demotion and a flush: HTTP %d %s", r.Status, r.Body)
	}
	if r := createCourse(demoted.Token); r.Status != 403 {
		t.Errorf("the demoted user's own token: HTTP %d %s, want 403", r.Status, r.Body)
	}

	// Step 6: the bootstrap admin is demoted; a flush must not bring its old
	// token back.
	if r := s.ChangeRole(t, admin2.Token, bootstrap.ID, "student", "active"); r.HTTP != http.StatusAccepted {
		t.Fatalf("demote the bootstrap admin: %+v, want 202 then completed", r)
	}
	if r := workerAdmin(bootstrap.Token); !stale(r) {
		t.Fatalf("the demoted admin's token on the audit-api failed-events API before any flush: HTTP %d %s, want 401 auth_entry_missing (the role change deleted the entry)", r.Status, r.Body)
	}
	flush()
	t.Run("a demoted admin's token stays refused by the audit-api failed-events API after a flush", func(t *testing.T) {
		if r := workerAdmin(bootstrap.Token); r.Status == 200 {
			t.Errorf("PRODUCT DEFECT: after FLUSHALL the audit-api failed-events API accepts the old token of a demoted admin: a missing authorization entry must never grant access. HTTP %d", r.Status)
		} else if !stale(r) {
			t.Errorf("worker admin API with the demoted admin's token after a flush: HTTP %d %s, want 401 auth_entry_missing", r.Status, r.Body)
		}
	})

	// Step 7: rate-limit and idempotency state.
	const code = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	same := map[string]string{"X-Forwarded-For": "203.0.113.77"}
	limited := false
	for i := 0; i < 40 && !limited; i++ {
		r := call("GET", s.CourseURL+"/api/v1/certificates/verify/"+code, "", nil, same)
		limited = r.Status == 429
	}
	if !limited {
		t.Errorf("40 verifications from one address were never rate limited (429)")
	}
	flush()
	if r := call("GET", s.CourseURL+"/api/v1/certificates/verify/"+code, "", nil, same); r.Status != 404 {
		t.Errorf("verification right after a flush: HTTP %d, want 404 (the limit state is gone, the code is unknown)", r.Status)
	}
	if r := call("POST", s.CourseURL+"/api/v1/enrollments", students[0].Token, map[string]string{"course_id": course.ID.String()},
		map[string]string{"Idempotency-Key": "e10-" + students[0].ID.String()}); r.Status >= 500 {
		t.Errorf("a retried enrollment after the flush: HTTP %d %s, want a 202 naming the same id or a clean 4xx", r.Status, r.Body)
	}

	// Let the background enrollments finish while another flush lands in them.
	flush()
	bg.Wait()
	close(stopBG)
	// Every background enrollment read active once; it still does.
	created.Range(func(k, v any) bool {
		u := s.Login(t, v.(*harness.User).Email) // the last flush removed its entries
		if st, err := s.EnrollmentStatus(u, k.(uuid.UUID)); err != nil || st.Status != "active" {
			t.Errorf("background enrollment %s reads %+v (err %v), want active", k, st, err)
		}
		return true
	})

	// The worker survived and Asynq recovered: a student enrolling now gets mail.
	last := s.Login(t, students[13].Email) // its entries went with the flushes
	s.Enroll(t, last, course)
	enrolled.Store(last.Email, struct{}{})
	for _, name := range harness.Binaries {
		if !s.Proc(name).Running() {
			t.Fatalf("%s exited during the flushes", name)
		}
	}
	harness.Eventually(t, 2*time.Minute, "the enrollment mail of a student who enrolled after the flushes", func() error {
		msgs, err := s.Mailpit.MessagesToWithSubject(last.Email, "enrolled")
		if err != nil || len(msgs) != 1 {
			return harness.Errf("%d mails (err %v), want 1", len(msgs), err)
		}
		return nil
	})
	harness.Eventually(t, 3*time.Minute, "the scheduled jobs to tick after the flushes", func() error {
		if completedTicks(t, s)["identity:cleanup-signups"] == 0 {
			return harness.Errf("no completed identity:cleanup-signups tick in Redis")
		}
		return nil
	})

	// No event lost or applied twice.
	var want int64
	enrolled.Range(func(_, _ any) bool { want++; return true })
	s.WaitSettled(t, 3*time.Minute)
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != want {
		t.Errorf("enrollment rows %d, want %d (one per successful enrollment)", n, want)
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ? AND withdrawn_at IS NULL`, course.ID); n != want {
		t.Errorf("enrollments not withdrawn (seats taken plus the completed one) %d, want %d", n, want)
	}
	harness.Eventually(t, 3*time.Minute, "analytics, the archive and Mailpit to match the enrollments made", func() error {
		if cs := s.CourseStatsFor(t, s.Login(t, admin2.Email), course); cs.TotalEnrollments != want {
			return harness.Errf("course stats %+v, want %d enrollments", cs, want)
		}
		rows, err := s.EventRows()
		if err != nil {
			return err
		}
		for _, r := range rows {
			if n, err := s.Mongo.ArchivedEvents(r.EventID); err != nil || n != 1 {
				return harness.Errf("event %s archived %d times (err %v), want 1", r.EventID, n, err)
			}
		}
		total := 0
		for _, u := range students {
			msgs, err := s.Mailpit.MessagesToWithSubject(u.Email, "enrolled")
			if err != nil {
				return err
			}
			total += len(msgs)
		}
		if int64(total) != want {
			return harness.Errf("%d enrollment mails, want %d", total, want)
		}
		return nil
	})
	if fe, err := s.Mongo.Count("failed_events", nil); err != nil || fe != 0 {
		t.Errorf("failed_events holds %d documents (err %v), want 0", fe, err)
	}
	if n := obs.fiveXX(); len(n) > 0 {
		t.Errorf("%d responses were 5xx, a transport error or an unexpected non-201 enrollment (shown as 598 and 599) across the flushes: %v", len(n), n)
	}
	t.Logf("%d requests observed across the flushes, none a 5xx", obs.total())
}

// promoted registers a user and gives it role through the admin API (token
// version 2), then logs in again so the token carries the role.
func promoted(t *testing.T, s *harness.Stack, role string) *harness.User {
	t.Helper()
	email := fmt.Sprintf("%s-%s@e2e.example.test", role, uuid.NewString()[:8])
	s.Register(t, email, role+" E2E")
	u := s.Login(t, email)
	s.ChangeRole(t, s.AdminToken(t), u.ID, role, "active") // 202, then completed
	return s.Login(t, email)
}

// statusLog collects the status of every request a scenario sends, so "no 5xx
// anywhere" is one assertion at the end.
type statusLog struct {
	mu   sync.Mutex
	seen []string
	bad  []string
}

func (l *statusLog) add(what string, status int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, what)
	if status >= 500 {
		l.bad = append(l.bad, fmt.Sprintf("%s -> %d", what, status))
	}
}

func (l *statusLog) fiveXX() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.bad...)
}

func (l *statusLog) total() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.seen)
}
