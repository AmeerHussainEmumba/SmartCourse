//go:build e2e

package e2e_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// The scenarios of this file cover what changed when events moved from an
// outbox and a relay to Temporal workflows (ADR-0037): who caused an event, what
// happens when Temporal is unreachable, when a worker dies between the database
// step and the publish, when a request is repeated, and whether concurrent
// writes still converge in the consumers.

// enrollRaw posts an enrollment and returns the response.
func enrollRaw(s *harness.Stack, u *harness.User, c *harness.Course, headers map[string]string) (*harness.Response, error) {
	return harness.DoFull("POST", s.CourseURL+"/api/v1/enrollments", u.Token, map[string]string{"course_id": c.ID.String()}, headers)
}

// eventsOf returns the published events of eventType whose payload field key is value.
func eventsOf(t *testing.T, s *harness.Stack, eventType, key, value string) []harness.EventRow {
	t.Helper()
	rows, err := s.EventRows()
	if err != nil {
		t.Fatal(err)
	}
	var out []harness.EventRow
	for _, r := range rows {
		if r.EventType == eventType && fmt.Sprint(r.Payload[key]) == value {
			out = append(out, r)
		}
	}
	return out
}

// TestE2E_F1_EventsKeepTheirActor is the audit property of the event envelope
// (RFC 6.4) after the move to workflows: the activity that writes an event does
// not run in the request, so the authenticated user travels as a Temporal header
// (eventflow.ActorPropagator).
//
// Assertions:
//   - student_enrolled carries the student's id as actor_id.
//   - user_role_changed (the admin promotes an instructor) carries the admin's id.
//   - Events nobody authenticated for (user_registered, course_published, which
//     the publish workflow produces) carry no actor.
func TestE2E_F1_EventsKeepTheirActor(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	admin := s.Login(t, s.AdminEmail())
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	s.Enroll(t, student, course)
	s.WaitSettled(t, time.Minute)

	one := func(eventType, key, value string) harness.EventRow {
		t.Helper()
		rows := eventsOf(t, s, eventType, key, value)
		if len(rows) != 1 {
			t.Fatalf("%s with %s=%s: %d events on the topics, want 1", eventType, key, value, len(rows))
		}
		return rows[0]
	}
	if got := one("enrollment.student_enrolled", "student_id", student.ID.String()).ActorID; got != student.ID.String() {
		t.Errorf("student_enrolled actor_id %q, want the student %s", got, student.ID)
	}
	if got := one("identity.user_role_changed", "user_id", inst.ID.String()).ActorID; got != admin.ID.String() {
		t.Errorf("user_role_changed actor_id %q, want the admin %s", got, admin.ID)
	}
	if got := one("identity.user_registered", "user_id", student.ID.String()).ActorID; got != "" {
		t.Errorf("user_registered actor_id %q, want none (nobody was authenticated)", got)
	}
	if got := one("course.course_published", "course_id", course.ID.String()).ActorID; got != "" {
		t.Errorf("course_published actor_id %q, want none (the publish workflow is a system flow)", got)
	}
}

// TestE2E_F2_TemporalDown pins the price of putting Temporal in the write path:
// with Temporal unreachable a write that needs a flow is refused cleanly, and
// nothing half-happens.
//
// Assertions:
//   - With the Temporal container stopped, POST /enrollments answers 503 within
//     about 5 seconds (the workflow start is bounded at 5 s; measured 2.5 s), not a hang.
//   - Nothing was committed: no enrollment row, no event on any topic.
//   - Reads still work (GET /courses 200).
//   - When Temporal is back the same request succeeds (201), and its event is
//     published exactly once.
func TestE2E_F2_TemporalDown(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	s.WaitSettled(t, time.Minute)

	s.StopTemporal(t)
	restarted := false
	t.Cleanup(func() { // the server is shared with later scenarios
		if !restarted {
			s.StartTemporal(t)
		}
	})

	began := time.Now()
	resp, err := enrollRaw(s, student, course, nil)
	took := time.Since(began)
	t.Logf("F2: enroll answered after %s (err %v)", took.Round(time.Millisecond), err)
	if err != nil || resp.Status != http.StatusServiceUnavailable {
		t.Fatalf("enroll with Temporal down: %+v (err %v), want 503", resp, err)
	}
	if took > 7*time.Second {
		t.Errorf("the refusal took %s, want 5 s plus margin at most", took.Round(time.Second))
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != 0 {
		t.Errorf("%d enrollment rows committed while the flow could not start, want 0", n)
	}
	if code, body, err := harness.Do("GET", s.CourseURL+"/api/v1/courses", "", nil); err != nil || code != http.StatusOK {
		t.Errorf("GET /courses with Temporal down: HTTP %d %s (err %v), want 200", code, body, err)
	}

	s.StartTemporal(t)
	restarted = true
	var enrollmentID string
	harness.Eventually(t, 2*time.Minute, "the enrollment to succeed once Temporal is back", func() error {
		r, err := enrollRaw(s, student, course, nil)
		if err != nil || r.Status != http.StatusCreated {
			return harness.Errf("%+v (err %v)", r, err)
		}
		var body struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(r.Body, &body)
		enrollmentID = body.ID
		return nil
	})
	s.WaitSettled(t, 2*time.Minute)
	if rows := eventsOf(t, s, "enrollment.student_enrolled", "enrollment_id", enrollmentID); len(rows) != 1 {
		t.Errorf("%d student_enrolled events for the enrollment, want 1", len(rows))
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != 1 {
		t.Errorf("%d enrollment rows, want 1", n)
	}
}

// TestE2E_F3_WorkerKilledBetweenCommitAndPublish is the gap the outbox closed and
// the workflow must close too: a change has committed, its event is not out yet,
// and the process dies.
//
// Steps: stop Kafka (so the publish is still pending when the worker dies),
// enroll (201: the database step committed), kill -9 course-worker, start Kafka,
// start course-worker.
//
// Assertions: the event is published exactly once (one record on the topic), and
// each consumer applied it once (processed_events, one mail, one analytics
// enrollment).
func TestE2E_F3_WorkerKilledBetweenCommitAndPublish(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	s.WaitSettled(t, time.Minute)

	s.StopKafka(t)
	enrollment := s.Enroll(t, student, course) // committed; the publish is pending
	harness.Eventually(t, time.Minute, "the publish to be pending in Temporal", func() error {
		if n, err := s.PublishesPending(t); err != nil || n < 1 {
			return harness.Errf("%d publishes pending (err %v)", n, err)
		}
		return nil
	})
	s.Kill(harness.CourseWorker)
	s.StartKafka(t)
	harness.Eventually(t, time.Minute, "the broker to answer again", func() error {
		_, err := s.ReadTopic("course.events")
		return err
	})
	s.Start(t, harness.CourseWorker)
	s.WaitEventsSent(t, 3*time.Minute)
	s.WaitSettled(t, 3*time.Minute)

	eventID, err := s.EventIDFor("enrollment.student_enrolled", "enrollment_id", enrollment.String())
	if err != nil {
		t.Fatalf("the event of the committed enrollment never reached the topic: %v", err)
	}
	recs, err := s.ReadTopic("enrollment.events")
	if err != nil {
		t.Fatal(err)
	}
	if n := countEvent(recs, eventID); n != 1 {
		t.Errorf("%d records of the event on its topic, want 1", n)
	}
	for _, consumer := range []string{"analytics-aggregator", "notification-dispatcher", "audit-archiver"} {
		if n, err := s.ProcessedCount(consumer, eventID); err != nil || n != 1 {
			t.Errorf("%s applied the event %d times (err %v), want 1", consumer, n, err)
		}
	}
	harness.Eventually(t, time.Minute, "one enrollment mail", func() error {
		if msgs, err := s.Mailpit.MessagesToWithSubject(student.Email, "enrolled"); err != nil || len(msgs) != 1 {
			return harness.Errf("%d mails (err %v), want 1", len(msgs), err)
		}
		return nil
	})
	if cs := s.CourseStatsFor(t, inst, course); cs.TotalEnrollments != 1 {
		t.Errorf("course stats %+v, want one enrollment", cs)
	}
}

// TestE2E_F6_WorkerStartsWhileKafkaIsDown: a restart during a Kafka outage must
// not stop the publish workflows. course-worker builds its Kafka producer on the
// first publish (eventbus.LazyPublisher), so it starts, keeps polling Temporal
// and retries the publish; the event goes out once Kafka is back.
//
// Steps: stop Kafka, enroll (201: committed, publish pending), kill -9
// course-worker, start it again while Kafka is still down, wait, start Kafka.
//
// Assertions: the restarted worker stays up with Kafka down; the publish is still
// pending; after Kafka returns the event is on the topic exactly once and the
// workflow backlog drains.
func TestE2E_F6_WorkerStartsWhileKafkaIsDown(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	s.WaitSettled(t, time.Minute)

	s.StopKafka(t)
	restarted := false
	t.Cleanup(func() { // the broker is shared with later scenarios
		if !restarted {
			s.StartKafka(t)
		}
	})
	enrollment := s.Enroll(t, student, course)
	harness.Eventually(t, time.Minute, "the publish to be pending in Temporal", func() error {
		if n, err := s.PublishesPending(t); err != nil || n < 1 {
			return harness.Errf("%d publishes pending (err %v)", n, err)
		}
		return nil
	})
	s.Kill(harness.CourseWorker)
	if err := s.Proc(harness.CourseWorker).Start(); err != nil {
		t.Fatalf("course-worker did not start with Kafka down: %v", err)
	}
	time.Sleep(20 * time.Second) // longer than any start-up step it used to fail on
	if !s.Proc(harness.CourseWorker).Running() {
		t.Fatal("course-worker exited while Kafka was down; see its output")
	}
	if n, err := s.PublishesPending(t); err != nil || n < 1 {
		t.Errorf("%d publishes pending with Kafka still down (err %v), want the event still waiting", n, err)
	}

	s.StartKafka(t)
	restarted = true
	s.WaitEventsSent(t, 3*time.Minute)
	s.WaitSettled(t, 3*time.Minute)

	eventID, err := s.EventIDFor("enrollment.student_enrolled", "enrollment_id", enrollment.String())
	if err != nil {
		t.Fatalf("the event of the committed enrollment never reached the topic: %v", err)
	}
	recs, err := s.ReadTopic("enrollment.events")
	if err != nil {
		t.Fatal(err)
	}
	if n := countEvent(recs, eventID); n != 1 {
		t.Errorf("%d records of the event on its topic, want 1", n)
	}
}

// TestE2E_F7_DeadWorkerIs503NotAHangAndTheRetryGetsTheOriginalAnswer: with no
// worker running, the workflow is queued and nobody answers. The request must end
// at the runner's result bound with a 503 (not hang until the client gives up),
// and once the worker is back the same Idempotency-Key must return the enrollment
// the first request made, not a second run's "already enrolled".
//
// Steps: kill -9 course-worker, POST /enrollments with an Idempotency-Key, start
// course-worker, repeat the request with the same key.
//
// Assertions: the first request answers 503 temporarily_unavailable before the
// client's own timeout (bound: the runner's 20 s result timeout plus a margin); the
// repeated request answers 201 with the same enrollment id as the row in the
// database; one enrollment row and exactly one student_enrolled event exist.
func TestE2E_F7_DeadWorkerIs503NotAHangAndTheRetryGetsTheOriginalAnswer(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	s.WaitSettled(t, time.Minute)

	s.Kill(harness.CourseWorker)
	restarted := false
	t.Cleanup(func() { // the stack is shared with later scenarios
		if !restarted {
			s.Start(t, harness.CourseWorker)
		}
	})

	key := map[string]string{"Idempotency-Key": uuid.NewString()}
	began := time.Now()
	first, err := enrollRaw(s, student, course, key)
	took := time.Since(began)
	if err != nil {
		t.Fatalf("enroll with the worker dead: %v after %s, want a 503 answer, not a hang", err, took.Round(time.Second))
	}
	if first.Status != http.StatusServiceUnavailable || first.ErrorCode() != "temporarily_unavailable" {
		t.Fatalf("enroll with the worker dead: %d %s, want 503 temporarily_unavailable", first.Status, first.Body)
	}
	// libs/eventflow DefaultResultTimeout (20 s); this module does not import it.
	if limit := 20*time.Second + 8*time.Second; took > limit {
		t.Errorf("the 503 took %s, want within %s", took.Round(time.Second), limit)
	}
	t.Logf("F7: dead worker answered 503 after %s", took.Round(time.Millisecond))

	s.Start(t, harness.CourseWorker)
	restarted = true
	second, err := enrollRaw(s, student, course, key)
	if err != nil || second.Status != http.StatusCreated {
		t.Fatalf("the same key after the worker is back: %+v (err %v), want 201 (the original enrollment, not 409)", second, err)
	}
	s.WaitSettled(t, 2*time.Minute)

	var rows []string
	if err := s.DB().Raw(`SELECT id::text FROM course.enrollments WHERE course_id = ? AND student_id = ?`, course.ID, student.ID).Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("%d enrollment rows, want 1", len(rows))
	}
	if !strings.Contains(string(second.Body), rows[0]) {
		t.Errorf("the answer %s does not name the enrollment %s the first request made", second.Body, rows[0])
	}
	if evs := eventsOf(t, s, "enrollment.student_enrolled", "student_id", student.ID.String()); len(evs) != 1 {
		t.Errorf("%d student_enrolled events, want 1", len(evs))
	}
}

// TestE2E_F8_RejectedRequestIsNotAWorkflowFailure: a request the flow rejects
// ("already enrolled", a 409) is the system answering correctly. It must not feed
// workflow_failed_total (the WorkflowFailures alert); it is counted on
// workflow_rejected_total.
//
// Assertions: after one enrollment and one duplicate enrollment (409), on
// course-worker's /metrics workflow_failed_total did not move and
// workflow_rejected_total rose by exactly one.
func TestE2E_F8_RejectedRequestIsNotAWorkflowFailure(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	s.WaitSettled(t, time.Minute)

	before, err := s.Metrics(harness.CourseWorker)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := enrollRaw(s, student, course, nil); err != nil || r.Status != http.StatusCreated {
		t.Fatalf("enroll: %+v (err %v), want 201", r, err)
	}
	if r, err := enrollRaw(s, student, course, nil); err != nil || r.Status != http.StatusConflict {
		t.Fatalf("duplicate enroll: %+v (err %v), want 409", r, err)
	}
	s.WaitSettled(t, time.Minute)
	after, err := s.Metrics(harness.CourseWorker)
	if err != nil {
		t.Fatal(err)
	}
	if d := after.Sum("workflow_failed_total") - before.Sum("workflow_failed_total"); d != 0 {
		t.Errorf("workflow_failed_total rose by %v for a rejected request, want 0", d)
	}
	if d := after.Sum("workflow_rejected_total") - before.Sum("workflow_rejected_total"); d != 1 {
		t.Errorf("workflow_rejected_total rose by %v, want 1", d)
	}
}

// TestE2E_F4_RepeatedRequestMakesOneEnrollmentAndOneEvent: a client that repeats
// a request (a timeout, a retry) must not enroll twice or emit a second event.
//
// Assertions: the same Idempotency-Key sent twice answers 201 both times (the
// second a replay), one enrollment row exists, and exactly one student_enrolled
// event is on the topic. Two requests that carry different keys for the same
// student and course are two requests: the second is refused (already enrolled)
// and adds no event.
func TestE2E_F4_RepeatedRequestMakesOneEnrollmentAndOneEvent(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	s.WaitSettled(t, time.Minute)

	key := map[string]string{"Idempotency-Key": uuid.NewString()}
	first, err := enrollRaw(s, student, course, key)
	if err != nil || first.Status != http.StatusCreated {
		t.Fatalf("first request: %+v (err %v), want 201", first, err)
	}
	second, err := enrollRaw(s, student, course, key)
	if err != nil || second.Status != http.StatusCreated || second.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("repeated request: %+v (err %v), want the stored 201 (Idempotent-Replayed)", second, err)
	}
	other, err := enrollRaw(s, student, course, map[string]string{"Idempotency-Key": uuid.NewString()})
	if err != nil || other.Status != http.StatusConflict || other.ErrorCode() != "already_enrolled" {
		t.Fatalf("a new request for the same student and course: %+v (err %v), want 409 already_enrolled", other, err)
	}
	s.WaitSettled(t, time.Minute)
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ? AND student_id = ?`, course.ID, student.ID); n != 1 {
		t.Errorf("%d enrollment rows, want 1", n)
	}
	if rows := eventsOf(t, s, "enrollment.student_enrolled", "student_id", student.ID.String()); len(rows) != 1 {
		t.Errorf("%d student_enrolled events, want 1", len(rows))
	}
}

// TestE2E_F5_ConcurrentEnrollAndWithdrawConverge checks ordering across
// workflows: events of one course are published by separate workflows, so they can
// reach Kafka out of the order the changes committed in; the mirrors' event_seq
// guard must still leave analytics equal to the course's own truth.
//
// Steps: 24 students enroll in one course at once; the even-numbered ones then
// withdraw at once, and every fourth of those enrolls again, all concurrently.
//
// Assertions: after everything settles, every enrollment's status in
// analytics.enrollment_mirror equals its status in course.enrollments, and the
// analytics active count equals the course's enrollment_count.
func TestE2E_F5_ConcurrentEnrollAndWithdrawConverge(t *testing.T) {
	const students = 24
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	course := s.PublishedCourse(t, inst, 1)
	users := s.NewStudents(t, students, 6)
	s.WaitSettled(t, time.Minute)

	type enrolled struct {
		id  uuid.UUID
		err error
	}
	results := make([]enrolled, students)
	var wg sync.WaitGroup
	for i, u := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := enrollRaw(s, u, course, nil)
			if err != nil || r.Status != http.StatusCreated {
				results[i].err = fmt.Errorf("enroll %d: %+v (err %v)", i, r, err)
				return
			}
			var b struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(r.Body, &b)
			results[i].id, results[i].err = uuid.Parse(b.ID)
		}()
	}
	wg.Wait()
	for _, r := range results {
		if r.err != nil {
			t.Fatal(r.err)
		}
	}
	var wg2 sync.WaitGroup
	var mu sync.Mutex
	var failures []error
	fail := func(err error) { mu.Lock(); failures = append(failures, err); mu.Unlock() }
	for i, u := range users {
		if i%2 != 0 {
			continue
		}
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			code, body, err := harness.Do("DELETE", s.CourseURL+"/api/v1/enrollments/"+results[i].id.String(), u.Token, nil)
			if err != nil || code/100 != 2 {
				fail(fmt.Errorf("withdraw %d: HTTP %d %s (err %v)", i, code, body, err))
				return
			}
			if i%4 == 0 {
				if r, err := enrollRaw(s, u, course, nil); err != nil || r.Status != http.StatusCreated {
					fail(fmt.Errorf("re-enroll %d: %+v (err %v)", i, r, err))
				}
			}
		}()
	}
	wg2.Wait()
	for _, err := range failures {
		t.Error(err)
	}
	s.WaitSettled(t, 3*time.Minute)

	type row struct {
		ID     string
		Status string
	}
	var truth, mirror []row
	harness.Eventually(t, 2*time.Minute, "analytics.enrollment_mirror to equal course.enrollments", func() error {
		if err := s.DB().Raw(`SELECT id::text AS id, status FROM course.enrollments WHERE course_id = ? ORDER BY id`, course.ID).Scan(&truth).Error; err != nil {
			return err
		}
		if err := s.DB().Raw(`SELECT enrollment_id::text AS id, status FROM analytics.enrollment_mirror WHERE course_id = ? ORDER BY enrollment_id`, course.ID).Scan(&mirror).Error; err != nil {
			return err
		}
		if len(truth) != len(mirror) {
			return harness.Errf("%d enrollments in the course, %d in the mirror", len(truth), len(mirror))
		}
		for i := range truth {
			if truth[i] != mirror[i] {
				return harness.Errf("enrollment %s: course says %q, the mirror says %q", truth[i].ID, truth[i].Status, mirror[i].Status)
			}
		}
		return nil
	})
	var active int64
	for _, r := range truth {
		if r.Status == "active" {
			active++
		}
	}
	if n := s.MustCount(t, `SELECT enrollment_count FROM course.courses WHERE id = ?`, course.ID); n != active {
		t.Errorf("courses.enrollment_count %d, active enrollments %d", n, active)
	}
	harness.Eventually(t, time.Minute, "course stats to show the active count", func() error {
		if cs := s.CourseStatsFor(t, inst, course); cs.ActiveEnrollments != active {
			return harness.Errf("course stats %+v, want %d active", cs, active)
		}
		return nil
	})
}

// TestE2E_F9_FailedPublishLeavesNothingBehind: a publish that fails after the
// index and cache steps have written removes what it wrote (CleanupFailedPublish),
// and never touches the live version.
//
// The fault: a trigger in the course schema refuses any change to
// courses.published_version_id, so PromoteAndPublish, the last step, fails (and
// retries, and fails) after IndexSearch and WarmCache have already written the
// failed version's search-index row and its cache key. The trigger is dropped
// when the scenario ends.
//
// Two courses, two cases:
//   - A: version 1 is live, a version 2 draft is published and fails. Version 2's
//     row and key are removed; version 1's row, its key, the search result and the
//     detail page are intact.
//   - B: a never-published course whose first publish fails. It ends with no
//     index row and no key, and is neither in search nor readable.
//
// Assertions are polled: the state turns publish_failed first and the cleanup
// runs right after, as the workflow's last step.
func TestE2E_F9_FailedPublishLeavesNothingBehind(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	live := s.PublishedCourse(t, inst, 1) // A: version 1 is live
	first := s.NewCourse(t, inst, 1, 100) // B: never published
	s.WaitSettled(t, time.Minute)

	rdb := s.Env.RDB
	cacheKey := func(c *harness.Course, version int) string {
		return fmt.Sprintf("course:detail:%s:v%d", c.ID, version)
	}
	exists := func(key string) bool {
		n, err := rdb.Exists(t.Context(), key).Result()
		if err != nil {
			t.Fatalf("redis EXISTS %s: %v", key, err)
		}
		return n == 1
	}
	versionID := func(c *harness.Course, number int) string {
		t.Helper()
		var id string
		if err := s.DB().Raw(`SELECT id::text FROM course.course_versions WHERE course_id = ? AND version_number = ?`, c.ID, number).Row().Scan(&id); err != nil {
			t.Fatalf("version %d of %s: %v", number, c.Slug, err)
		}
		return id
	}
	indexRows := func(c *harness.Course, versionID string) int64 {
		return s.MustCount(t, `SELECT count(*) FROM course.course_search_index WHERE course_id = ? AND version_id = ?`, c.ID, versionID)
	}
	inSearch := func(c *harness.Course) bool {
		code, raw, err := harness.Do("GET", s.CourseURL+"/api/v1/courses/search?q="+c.Slug, "", nil)
		if err != nil || code != http.StatusOK {
			t.Fatalf("GET /courses/search: HTTP %d %s (err %v)", code, raw, err)
		}
		return strings.Contains(string(raw), c.ID.String())
	}

	v1 := versionID(live, 1)
	if indexRows(live, v1) != 1 || !exists(cacheKey(live, 1)) || !inSearch(live) {
		t.Fatalf("precondition: the live course must have its index row (%d), its cache key (%v) and be in search (%v)",
			indexRows(live, v1), exists(cacheKey(live, 1)), inSearch(live))
	}

	// The fault, dropped at the end whatever happens.
	for _, q := range []string{
		`CREATE OR REPLACE FUNCTION course.f9_refuse_promotion() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'f9: promotion refused'; END $$`,
		`CREATE TRIGGER f9_refuse_promotion BEFORE UPDATE OF published_version_id ON course.courses FOR EACH ROW EXECUTE FUNCTION course.f9_refuse_promotion()`,
	} {
		if err := s.DB().Exec(q).Error; err != nil {
			t.Fatalf("install the fault: %v", err)
		}
	}
	t.Cleanup(func() {
		_ = s.DB().Exec(`DROP TRIGGER IF EXISTS f9_refuse_promotion ON course.courses`).Error
		_ = s.DB().Exec(`DROP FUNCTION IF EXISTS course.f9_refuse_promotion()`).Error
	})

	// A: a version 2 draft (the API copies the live version), published and refused.
	code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/courses/"+live.ID.String()+"/draft", inst.Token, nil)
	if err != nil || code != http.StatusCreated {
		t.Fatalf("POST /courses/{id}/draft: HTTP %d %s (err %v), want 201", code, body, err)
	}
	publishRaw(t, s, inst, live)
	// B: the first publish of a course, refused.
	publishRaw(t, s, inst, first)

	// The promote retries with backoff before the publish is given up.
	for _, c := range []*harness.Course{live, first} {
		harness.Eventually(t, 3*time.Minute, "publish-status publish_failed for "+c.Slug, func() error {
			if st := s.PublishState(t, inst, c); st != "publish_failed" {
				return harness.Errf("publish-status %q", st)
			}
			return nil
		})
	}
	v2 := versionID(live, 2)

	// What the failed attempts wrote is removed, and nothing else. One poll for
	// both courses that reports everything still left, so a failure names it all.
	harness.Eventually(t, time.Minute, "the failed publishes of A (version 2) and B (version 1) to leave no index row and no cache key", func() error {
		var left []string
		if n := indexRows(live, v2); n != 0 {
			left = append(left, fmt.Sprintf("A: %d index row(s) of the failed version 2", n))
		}
		if exists(cacheKey(live, 2)) {
			left = append(left, "A: cache key "+cacheKey(live, 2))
		}
		if n := s.MustCount(t, `SELECT count(*) FROM course.course_search_index WHERE course_id = ?`, first.ID); n != 0 {
			left = append(left, fmt.Sprintf("B: %d index row(s)", n))
		}
		if exists(cacheKey(first, 1)) {
			left = append(left, "B: cache key "+cacheKey(first, 1))
		}
		if len(left) > 0 {
			return harness.Errf("left behind: %s", strings.Join(left, "; "))
		}
		return nil
	})
	if inSearch(first) {
		t.Errorf("the course whose first publish failed is in search")
	}
	if code, _, _ := harness.Do("GET", s.CourseURL+"/api/v1/courses/"+first.Slug, "", nil); code != http.StatusNotFound {
		t.Errorf("GET detail of the never-published course: HTTP %d, want 404", code)
	}

	// The live version of A is untouched.
	if n := indexRows(live, v1); n != 1 {
		t.Errorf("the live version's index row: %d, want 1", n)
	}
	if !exists(cacheKey(live, 1)) {
		t.Errorf("the live version's cache key %s was removed", cacheKey(live, 1))
	}
	if !inSearch(live) {
		t.Errorf("the live course is no longer found by search")
	}
	l, err := fetchLive(s.CourseURL, live.Slug)
	if err != nil || l.VersionID != v1 {
		t.Errorf("the live detail = %+v (err %v), want version %s", l, err, v1)
	}
	if got := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ? AND published_version_id::text = ?`, live.ID, v1); got != 1 {
		t.Errorf("courses.published_version_id of A is not version 1 any more")
	}
}

// TestE2E_F10_OnlyStudentsEnroll: POST /enrollments admits students only. An
// instructor (here the course's own instructor) and an admin are refused with
// 403, nothing is committed and nothing is published; a student still enrolls.
//
// Assertions: the instructor's and the admin's requests answer 403 forbidden;
// afterwards the course has no enrollment row, enrollment_count is 0 and no
// student_enrolled event of the course exists on any topic; a student's request
// answers 201, leaving one row and exactly one event.
func TestE2E_F10_OnlyStudentsEnroll(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	admin := &harness.User{Token: s.AdminToken(t)}
	course := s.PublishedCourse(t, inst, 5)
	s.WaitSettled(t, time.Minute)

	for name, u := range map[string]*harness.User{"the course's own instructor": inst, "an admin": admin} {
		resp, err := enrollRaw(s, u, course, nil)
		if err != nil || resp.Status != http.StatusForbidden || resp.ErrorCode() != "forbidden" {
			t.Errorf("%s: POST /enrollments = %+v (err %v), want 403 forbidden", name, resp, err)
		}
	}
	s.WaitSettled(t, time.Minute)
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != 0 {
		t.Errorf("%d enrollment rows after the refused requests, want 0", n)
	}
	if n := s.MustCount(t, `SELECT enrollment_count FROM course.courses WHERE id = ?`, course.ID); n != 0 {
		t.Errorf("enrollment_count = %d after the refused requests, want 0", n)
	}
	if rows := eventsOf(t, s, "enrollment.student_enrolled", "course_id", course.ID.String()); len(rows) != 0 {
		t.Errorf("%d student_enrolled events for the course after the refused requests, want 0", len(rows))
	}

	resp, err := enrollRaw(s, student, course, nil)
	if err != nil || resp.Status != http.StatusCreated {
		t.Fatalf("a student's POST /enrollments = %+v (err %v), want 201", resp, err)
	}
	s.WaitSettled(t, time.Minute)
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != 1 {
		t.Errorf("%d enrollment rows after the student's request, want 1", n)
	}
	if rows := eventsOf(t, s, "enrollment.student_enrolled", "course_id", course.ID.String()); len(rows) != 1 {
		t.Errorf("%d student_enrolled events after the student's request, want 1", len(rows))
	}
}
