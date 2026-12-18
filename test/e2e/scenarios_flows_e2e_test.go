//go:build e2e

package e2e_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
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
//   - course_published carries the instructor who asked to publish (course-api
//     starts the run with the request's actor); user_activated carries none.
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
	if got := one("identity.user_activated", "user_id", student.ID.String()).ActorID; got != "" {
		t.Errorf("user_activated actor_id %q, want none (nobody was authenticated)", got)
	}
	if got := one("course.course_published", "course_id", course.ID.String()).ActorID; got != inst.ID.String() {
		t.Errorf("course_published actor_id %q, want the instructor %s who asked to publish", got, inst.ID)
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
//   - When Temporal is back the same request (same Idempotency-Key) enrolls
//     (201), the enrollment is active, and its event is published exactly once.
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

	key := enrollKey()
	began := time.Now()
	resp, err := enrollRaw(s, student, course, key)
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
		r, err := enrollRaw(s, student, course, key)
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
	if st, err := s.EnrollmentStatus(student, uuid.MustParse(enrollmentID)); err != nil || st.Status != "active" {
		t.Errorf("the enrollment reads %+v (err %v), want active", st, err)
	}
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
// enroll (201: the database step committed), kill -9 the orchestrator (it runs the workflow and
// publishes the event), start Kafka, start the orchestrator.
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
	s.Kill(harness.OrchestratorWorker) // the process that runs the workflow and publishes the event
	s.StartKafka(t)
	harness.Eventually(t, time.Minute, "the broker to answer again", func() error {
		_, err := s.ReadTopic("course.events")
		return err
	})
	s.Start(t, harness.OrchestratorWorker)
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
// not stop the publish workflows. orchestrator-worker, the one publisher of events, builds its Kafka producer on the
// first publish (eventbus.LazyPublisher), so it starts, keeps polling Temporal
// and retries the publish; the event goes out once Kafka is back.
//
// Steps: stop Kafka, enroll (201: committed, publish pending), kill -9
// the orchestrator, start it again while Kafka is still down, wait, start Kafka.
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
	s.Kill(harness.OrchestratorWorker) // the one publisher of events (ADR-0039)
	if err := s.Proc(harness.OrchestratorWorker).Start(); err != nil {
		t.Fatalf("orchestrator-worker did not start with Kafka down: %v", err)
	}
	time.Sleep(20 * time.Second) // longer than any start-up step it used to fail on
	if !s.Proc(harness.OrchestratorWorker).Running() {
		t.Fatal("orchestrator-worker exited while Kafka was down; see its output")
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

// TestE2E_F7_DeadWorkerNeverHangsARequest: with no worker polling, a request must
// neither hang nor lose the change. Three kinds of flow behave differently and
// all are pinned here.
//
// Enroll waits for its workflow about 5 s and then answers 202 pending: the
// workflow stays queued, a retry with the same Idempotency-Key joins the same
// workflow (202 again), and once the worker is back the same key answers 201
// with the one enrollment. Withdraw waits for its answer the same 5 s and is a
// 503 temporarily_unavailable then, not a hang; the queued workflow still
// withdraws when the worker is back (ending the wait never cancels it).
// Archive only claims the course and starts its run: 202 at once, and the run
// archives the course when the worker is back.
//
// Steps: enroll the student in a second course; kill -9 the orchestrator (no
// worker polls the course flow queue); POST /enrollments with a key twice;
// POST /enrollments/{id}/withdraw for the second course; POST
// /courses/{id}/archive of a third; start the orchestrator; the same enroll key
// again.
//
// Assertions: both enroll requests answer 202 pending within the wait plus a
// margin and no enrollment row exists yet; the withdraw answers 503 within the
// bound and the enrollment is still active; the archive answers 202 and the
// course is not archived yet; afterwards the key answers 201 (one row, one
// student_enrolled event), the second enrollment is withdrawn and the third
// course archived.
func TestE2E_F7_DeadWorkerNeverHangsARequest(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	toLeave := s.PublishedCourse(t, inst, 1)
	toArchive := s.PublishedCourse(t, inst, 1)
	leaving := s.Enroll(t, student, toLeave)
	s.WaitSettled(t, time.Minute)

	s.Kill(harness.OrchestratorWorker) // no worker polls the course flow queue now
	restarted := false
	t.Cleanup(func() { // the stack is shared with later scenarios
		if !restarted {
			s.Start(t, harness.OrchestratorWorker)
		}
	})

	// course-api waits 5 s for a course flow (core/course/cmd/course-api/wire.go).
	const wait, margin = 5 * time.Second, 4 * time.Second
	key := enrollKey()
	for i := range 2 {
		began := time.Now()
		r, err := enrollRaw(s, student, course, key)
		took := time.Since(began)
		var body struct {
			Status string `json:"status"`
		}
		if err == nil {
			_ = json.Unmarshal(r.Body, &body)
		}
		if err != nil || r.Status != http.StatusAccepted || body.Status != "pending" {
			t.Fatalf("enroll %d with the worker dead: %+v (err %v) after %s, want 202 pending", i+1, r, err, took.Round(time.Millisecond))
		}
		if took > wait+margin {
			t.Errorf("enroll %d answered after %s with the worker dead, want within %s", i+1, took.Round(time.Millisecond), wait+margin)
		}
		t.Logf("F7: enroll %d answered 202 pending after %s", i+1, took.Round(time.Millisecond))
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != 0 {
		t.Fatalf("%d enrollment rows while no worker runs, want 0", n)
	}

	began := time.Now()
	wd, err := harness.DoFull("POST", s.CourseURL+"/api/v1/enrollments/"+leaving.String()+"/withdraw", student.Token, nil, nil)
	took := time.Since(began)
	if err != nil {
		t.Fatalf("withdraw with the worker dead: %v after %s, want a 503 answer, not a hang", err, took.Round(time.Second))
	}
	if wd.Status != http.StatusServiceUnavailable || wd.ErrorCode() != "temporarily_unavailable" {
		t.Fatalf("withdraw with the worker dead: %d %s, want 503 temporarily_unavailable", wd.Status, wd.Body)
	}
	if took > wait+margin {
		t.Errorf("the withdraw's 503 took %s, want within %s", took.Round(time.Second), wait+margin)
	}
	if st, err := s.EnrollmentStatus(student, leaving); err != nil || st.Status != "active" {
		t.Errorf("the enrollment reads %+v (err %v) while its withdraw is queued, want still active", st, err)
	}

	began = time.Now()
	arch, err := harness.DoFull("POST", s.CourseURL+"/api/v1/courses/"+toArchive.ID.String()+"/archive", inst.Token, nil, nil)
	if err != nil || arch.Status != http.StatusAccepted {
		t.Fatalf("archive with the worker dead: %+v (err %v), want 202 (the run is only started)", arch, err)
	}
	if took := time.Since(began); took > margin {
		t.Errorf("the archive's 202 took %s with the worker dead, want it independent of the worker", took.Round(time.Millisecond))
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ? AND archived_at IS NOT NULL`, toArchive.ID); n != 0 {
		t.Errorf("the course is archived while no worker runs the archive")
	}
	t.Logf("F7: withdraw answered 503 after %s", took.Round(time.Millisecond))

	s.Start(t, harness.OrchestratorWorker)
	restarted = true
	r, err := s.TryEnroll(student, course, key["Idempotency-Key"])
	if err != nil || r.HTTP != http.StatusCreated {
		t.Fatalf("the same key with the worker back: %+v (err %v), want 201", r, err)
	}
	s.WaitEnrollment(t, student, leaving, "withdrawn")
	harness.Eventually(t, time.Minute, "the queued archive to run", func() error {
		if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ? AND archived_at IS NOT NULL`, toArchive.ID); n != 1 {
			return harness.Errf("course not archived yet")
		}
		return nil
	})
	s.WaitSettled(t, 2*time.Minute)

	var rows []string
	if err := s.DB().Raw(`SELECT id::text FROM course.enrollments WHERE course_id = ? AND student_id = ?`, course.ID, student.ID).Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0] != r.ID.String() {
		t.Fatalf("enrollment rows %v, want exactly the answered id %s", rows, r.ID)
	}
	// The event reaches the topic a moment after the system settles: poll, then
	// check that it is exactly one.
	harness.Eventually(t, time.Minute, "the queued enrollment's event on its topic", func() error {
		if n := len(eventsOf(t, s, "enrollment.student_enrolled", "enrollment_id", r.ID.String())); n != 1 {
			return harness.Errf("%d student_enrolled events, want 1", n)
		}
		return nil
	})
}

// TestE2E_F8_RejectedRequestIsNotAWorkflowFailure: a request the flow rejects is
// the system answering correctly. It must not feed workflow_failed_total (the
// WorkflowFailures alert); it is counted on workflow_rejected_total.
//
// The refusal is the seat limit, which the enroll workflow's step decides under
// the course row lock: a second student enrolling in a course with one seat is
// refused (409 course_full) and no row is written.
//
// Assertions: after one enrollment and one refused enrollment (409
// course_full), on the orchestrator's /metrics workflow_failed_total did not
// move and workflow_rejected_total rose by exactly one.
func TestE2E_F8_RejectedRequestIsNotAWorkflowFailure(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	first, second := s.NewStudent(t), s.NewStudent(t)
	course := s.NewCourse(t, inst, 1, 1) // one seat
	s.StartPublish(t, inst, course)
	s.WaitPublished(t, inst, course)
	s.WaitSettled(t, time.Minute)

	before, err := s.Metrics(harness.OrchestratorWorker)
	if err != nil {
		t.Fatal(err)
	}
	s.Enroll(t, first, course)
	r, err := s.TryEnroll(second, course, "")
	if err != nil || r.HTTP != http.StatusConflict || r.Code != "course_full" {
		t.Fatalf("the second student's enrollment answered %+v (err %v), want 409 course_full", r, err)
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ? AND student_id = ?`, course.ID, second.ID); n != 0 {
		t.Errorf("%d enrollment rows for the refused student, want 0", n)
	}
	s.WaitSettled(t, time.Minute)
	after, err := s.Metrics(harness.OrchestratorWorker)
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
// Assertions: the same Idempotency-Key sent twice answers 201 both times with the
// same enrollment id (the key names the workflow, so the second request gets the
// first run's answer, no second workflow), one enrollment row exists, and
// exactly one student_enrolled event is on the topic. A request with a different
// key for the same student and course is refused (409 already_enrolled) and adds
// no event.
func TestE2E_F4_RepeatedRequestMakesOneEnrollmentAndOneEvent(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	s.WaitSettled(t, time.Minute)

	key := uuid.NewString()
	first, err := s.TryEnroll(student, course, key)
	if err != nil || first.HTTP != http.StatusCreated {
		t.Fatalf("first request: %+v (err %v), want 201", first, err)
	}
	second, err := s.TryEnroll(student, course, key)
	if err != nil || second.HTTP != http.StatusCreated || second.ID != first.ID {
		t.Fatalf("repeated request: %+v (err %v), want 201 naming the same enrollment %s", second, err, first.ID)
	}
	s.WaitEnrollment(t, student, first.ID, "active")

	other, err := enrollRaw(s, student, course, enrollKey())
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
// analytics.enrollment_mirror equals its status in course.enrollments (read
// from its dates), the instructor's student list holds exactly the active
// students, and the analytics active count equals the course's active count.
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
			// TryEnroll retries a 202 (still being decided) with the same key.
			r, err := s.TryEnroll(u, course, "")
			if err != nil || r.HTTP != http.StatusCreated {
				results[i].err = fmt.Errorf("enroll %d: %+v (err %v), want 201", i, r, err)
				return
			}
			results[i].id = r.ID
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
			// 200, or 503 when the workflow took longer than course-api waits
			// (it still runs): either way wait for the withdrawn status.
			code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/enrollments/"+results[i].id.String()+"/withdraw", u.Token, nil)
			if err != nil || (code != http.StatusOK && code != http.StatusServiceUnavailable) {
				fail(fmt.Errorf("withdraw %d: HTTP %d %s (err %v), want 200", i, code, body, err))
				return
			}
			if st, err := s.AwaitEnrollment(u, results[i].id, "withdrawn", 2*time.Minute); err != nil {
				fail(fmt.Errorf("withdrawal %d ended as %+v (err %v), want withdrawn", i, st, err))
				return
			}
			if i%4 == 0 {
				if r, err := s.TryEnroll(u, course, ""); err != nil || r.HTTP != http.StatusCreated {
					fail(fmt.Errorf("re-enroll %d: %+v (err %v), want 201", i, r, err))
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
		if err := s.DB().Raw(`SELECT id::text AS id, `+enrollmentStatusSQL+` AS status FROM course.enrollments WHERE course_id = ? ORDER BY id`, course.ID).Scan(&truth).Error; err != nil {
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
	raw := mustGet(t, s.CourseURL+"/api/v1/courses/"+course.ID.String()+"/students?limit=100", inst.Token)
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatal(err)
	}
	if int64(len(list.Items)) != active {
		t.Errorf("the instructor's student list has %d students, active enrollments %d", len(list.Items), active)
	}
	harness.Eventually(t, time.Minute, "course stats to show the active count", func() error {
		if cs := s.CourseStatsFor(t, inst, course); cs.ActiveEnrollments != active {
			return harness.Errf("course stats %+v, want %d active", cs, active)
		}
		return nil
	})
}

// TestE2E_F9_FailedPublishLeavesNothingBehind: a publish that fails after the
// BuildOutline step has warmed the draft's outline key removes what it wrote
// (the Release step drops the key), and never touches the live version.
//
// The fault: each draft gets a video lesson whose asset_key names a file in
// this course's prefix. The stack's object store is unreachable
// (harness/topology.go), so VerifyAssets fails and is retried (about 30 s)
// while BuildOutline, which runs beside it, writes the draft's outline key;
// then the run fails and Release unlocks the draft.
//
// Two courses, two cases:
//   - A: version 1 is live, a draft (copied through POST /courses/{id}/draft) is
//     published and fails. The draft's key is removed; the live version's key,
//     the search result and the public outline are intact.
//   - B: a never-published course whose first publish fails. It ends with no
//     outline key, and is neither in search nor readable.
//
// Assertions are polled: publish-status turns failed (at VerifyAssets) once
// Release has run.
func TestE2E_F9_FailedPublishLeavesNothingBehind(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	live := s.PublishedCourse(t, inst, 1) // A: version 1 is live
	first := s.NewCourse(t, inst, 1, 100) // B: never published
	s.WaitSettled(t, time.Minute)

	rdb := s.Env.RDB
	// core/course/clients/outlinecache.Key
	cacheKey := func(version uuid.UUID) string { return "course:outline:" + version.String() }
	exists := func(key string) bool {
		n, err := rdb.Exists(t.Context(), key).Result()
		if err != nil {
			t.Fatalf("redis EXISTS %s: %v", key, err)
		}
		return n == 1
	}
	inSearch := func(c *harness.Course) bool {
		code, raw, err := harness.Do("GET", s.CourseURL+"/api/v1/courses/search?q="+url.QueryEscape(c.Title), "", nil)
		if err != nil || code != http.StatusOK {
			t.Fatalf("GET /courses/search: HTTP %d %s (err %v)", code, raw, err)
		}
		return strings.Contains(string(raw), c.ID.String())
	}

	v1 := versionID(t, s, live, "live")
	before, err := fetchLive(s.CourseURL, live.Slug)
	if err != nil {
		t.Fatal(err)
	}
	// The catalogue reads the live outline through the cache, so a read warms it.
	if !exists(cacheKey(v1)) || !inSearch(live) {
		t.Fatalf("precondition: the live course must have its outline key (%v) and be in search (%v)", exists(cacheKey(v1)), inSearch(live))
	}

	// The fault: a lesson whose asset cannot be verified.
	withAsset := func(c *harness.Course, module uuid.UUID) {
		key := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".mp4"
		code, body, err := harness.Do("POST", s.CourseURL+"/api/v1/modules/"+module.String()+"/lessons", inst.Token, map[string]any{
			"title": "Video", "position": 1, "content_type": "video", "content": map[string]string{}, "asset_key": key,
		})
		if err != nil || code != http.StatusCreated {
			t.Fatalf("add a video lesson to %s: HTTP %d %s (err %v), want 201", c.Slug, code, body, err)
		}
	}
	// A: a draft copied from the live version, published and refused.
	draftA := newDraft(t, s, inst, live, "Failing")
	withAsset(live, draftA.Module)
	// B: the first publish of a course, refused.
	draftB := versionID(t, s, first, "draft")
	withAsset(first, first.Module)
	publishRaw(t, s, inst, live)
	publishRaw(t, s, inst, first)

	// BuildOutline runs beside the VerifyAssets retries and writes the drafts' keys.
	harness.Eventually(t, 25*time.Second, "BuildOutline to warm both drafts' outline keys", func() error {
		if !exists(cacheKey(draftA.Version)) || !exists(cacheKey(draftB)) {
			return harness.Errf("draft keys: A %v, B %v", exists(cacheKey(draftA.Version)), exists(cacheKey(draftB)))
		}
		return nil
	})
	for _, c := range []*harness.Course{live, first} {
		harness.Eventually(t, 3*time.Minute, "publish-status failed for "+c.Slug, func() error {
			if st := readPublishStatus(t, s, inst, c); st.Status != "failed" || !strings.Contains(st.FailedStep, "VerifyAssets") {
				return harness.Errf("publish-status %+v, want failed at VerifyAssets", st)
			}
			return nil
		})
	}

	// What the failed runs wrote is removed, and nothing else. One poll for
	// both courses that reports everything still left, so a failure names it all.
	harness.Eventually(t, time.Minute, "the failed publishes of A and B to leave no outline key", func() error {
		var left []string
		if exists(cacheKey(draftA.Version)) {
			left = append(left, "A: draft key "+cacheKey(draftA.Version))
		}
		if exists(cacheKey(draftB)) {
			left = append(left, "B: draft key "+cacheKey(draftB))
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
		t.Errorf("GET the outline of the never-published course: HTTP %d, want 404", code)
	}

	// The live version of A is untouched.
	if got := versionID(t, s, live, "live"); got != v1 {
		t.Errorf("the live version of A is %s, want %s", got, v1)
	}
	if !inSearch(live) {
		t.Errorf("the live course is no longer found by search")
	}
	if l, err := fetchLive(s.CourseURL, live.Slug); err != nil || l != before {
		t.Errorf("the live outline = %v (err %v), want %v", l, err, before)
	}
	if !exists(cacheKey(v1)) {
		t.Errorf("the live version's outline key %s is gone after a read", cacheKey(v1))
	}
}

// TestE2E_F10_OnlyStudentsEnroll: POST /enrollments admits students only. An
// instructor (here the course's own instructor) and an admin are refused with
// 403, nothing is committed and nothing is published; a student still enrolls.
//
// Assertions: the instructor's and the admin's requests answer 403 forbidden;
// afterwards the course has no enrollment row (no seat taken) and no
// student_enrolled event of the course exists on any topic; a student's request
// answers 201 and the enrollment is active, leaving one row and exactly one
// event.
func TestE2E_F10_OnlyStudentsEnroll(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	admin := &harness.User{Token: s.AdminToken(t)}
	course := s.PublishedCourse(t, inst, 5)
	s.WaitSettled(t, time.Minute)

	for name, u := range map[string]*harness.User{"the course's own instructor": inst, "an admin": admin} {
		resp, err := enrollRaw(s, u, course, enrollKey())
		if err != nil || resp.Status != http.StatusForbidden || resp.ErrorCode() != "forbidden" {
			t.Errorf("%s: POST /enrollments = %+v (err %v), want 403 forbidden", name, resp, err)
		}
	}
	s.WaitSettled(t, time.Minute)
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != 0 {
		t.Errorf("%d enrollment rows after the refused requests, want 0", n)
	}
	if rows := eventsOf(t, s, "enrollment.student_enrolled", "course_id", course.ID.String()); len(rows) != 0 {
		t.Errorf("%d student_enrolled events for the course after the refused requests, want 0", len(rows))
	}

	r, err := s.TryEnroll(student, course, "")
	if err != nil || r.HTTP != http.StatusCreated {
		t.Fatalf("a student's POST /enrollments = %+v (err %v), want 201", r, err)
	}
	s.WaitEnrollment(t, student, r.ID, "active")
	s.WaitSettled(t, time.Minute)
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != 1 {
		t.Errorf("%d enrollment rows after the student's request, want 1", n)
	}
	if rows := eventsOf(t, s, "enrollment.student_enrolled", "course_id", course.ID.String()); len(rows) != 1 {
		t.Errorf("%d student_enrolled events after the student's request, want 1", len(rows))
	}
}

// TestE2E_F11_EnrollmentStatusLifecycle: POST /enrollments waits about 5 s for
// its workflow; past that it answers 202 pending and the client sends the same
// request with the same Idempotency-Key for the answer. A refusal writes no row
// and is answered the same way every time.
//
// Steps: kill -9 the orchestrator so the workflow stays queued; enroll; read the
// student's enrollments; start the worker; send the same key again; read the
// enrollment as the student, as another student, and an unknown id. Separately
// a one-seat course: a second student's enrollment is refused, and the same
// key is sent again.
//
// Assertions:
//   - The 202 is {status: pending} with a message, and no enrollment exists yet
//     (the student's list does not show one).
//   - With the worker back the same key answers 201 with the enrollment, which
//     the student reads active; another student and an unknown id read 404 (an
//     id is never confirmed to anyone but its student).
//   - The student who loses the last seat gets 409 with the stable code
//     course_full and a message, the same answer again for the same key, no
//     row, and the seats taken stay 1.
func TestE2E_F11_EnrollmentStatusLifecycle(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	owner, other, loser := s.NewStudent(t), s.NewStudent(t), s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	oneSeat := s.NewCourse(t, inst, 1, 1)
	s.StartPublish(t, inst, oneSeat)
	s.WaitPublished(t, inst, oneSeat)
	s.WaitSettled(t, time.Minute)

	s.Kill(harness.OrchestratorWorker) // no worker polls the course flow queue now
	restarted := false
	t.Cleanup(func() { // the stack is shared with later scenarios
		if !restarted {
			s.Start(t, harness.OrchestratorWorker)
		}
	})

	key := enrollKey()
	resp, err := enrollRaw(s, owner, course, key)
	if err != nil || resp.Status != http.StatusAccepted {
		t.Fatalf("enroll: %+v (err %v), want 202", resp, err)
	}
	var pending struct {
		Status  string `json:"status"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(resp.Body, &pending)
	if pending.Status != "pending" || pending.Message == "" {
		t.Errorf("the 202 body = %s, want status pending with a message", resp.Body)
	}
	raw := mustGet(t, s.CourseURL+"/api/v1/enrollments", owner.Token)
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(raw, &list); err != nil || len(list.Items) != 0 {
		t.Errorf("the student's enrollments while the workflow is queued: %s (err %v), want none", raw, err)
	}

	s.Start(t, harness.OrchestratorWorker)
	restarted = true
	r, err := s.TryEnroll(owner, course, key["Idempotency-Key"])
	if err != nil || r.HTTP != http.StatusCreated {
		t.Fatalf("the same key with the worker back: %+v (err %v), want 201", r, err)
	}
	if st, err := s.EnrollmentStatus(owner, r.ID); err != nil || st.HTTP != http.StatusOK || st.Status != "active" {
		t.Errorf("owner reads %+v (err %v), want 200 active", st, err)
	}
	if st, err := s.EnrollmentStatus(other, r.ID); err != nil || st.HTTP != http.StatusNotFound {
		t.Errorf("another student reads %+v (err %v) of the enrollment, want 404", st, err)
	}
	if st, err := s.EnrollmentStatus(owner, uuid.New()); err != nil || st.HTTP != http.StatusNotFound {
		t.Errorf("an unknown id reads %+v (err %v), want 404", st, err)
	}

	// The last seat goes to the first; the second request is refused.
	s.Enroll(t, owner, oneSeat)
	loserKey := enrollKey()
	for i := range 2 {
		lost, err := enrollRaw(s, loser, oneSeat, loserKey)
		var e struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		if err == nil {
			_ = json.Unmarshal(lost.Body, &e)
		}
		if err != nil || lost.Status != http.StatusConflict || e.Code != "course_full" || e.Message == "" {
			t.Fatalf("the losing student's request %d: %+v (err %v), want 409 course_full with a message", i+1, lost, err)
		}
	}
	if n := activeEnrollments(t, s, oneSeat.ID); n != 1 {
		t.Errorf("seats taken = %d, want 1", n)
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, oneSeat.ID); n != 1 {
		t.Errorf("%d enrollment rows for the one-seat course, want 1", n)
	}
}
