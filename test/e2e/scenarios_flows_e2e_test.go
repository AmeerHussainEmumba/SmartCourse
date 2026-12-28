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
//   - When Temporal is back the same request (same Idempotency-Key) answers
//     202, the status read turns active, and its event is published exactly once.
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
	// The same key until Temporal takes the start (202), then the Location is
	// polled until the enrollment is active.
	var r harness.EnrollResult
	harness.Eventually(t, 2*time.Minute, "the enrollment to be accepted once Temporal is back", func() error {
		var err error
		if r, err = s.TryEnroll(student, course, key["Idempotency-Key"]); err != nil || r.HTTP != http.StatusAccepted {
			return harness.Errf("%+v (err %v)", r, err)
		}
		return nil
	})
	if !r.Active() {
		t.Fatalf("the same key once Temporal is back: %+v, want 202 then active", r)
	}
	enrollmentID := r.ID.String()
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
// enroll (202, then the status read is active: the database step committed), kill -9 the orchestrator (it runs the workflow and
// publishes the event), start Kafka, start the orchestrator.
//
// Assertions: the event is published exactly once (one record on the topic), and
// each consumer applied it once (ProcessedCount, one mail, one analytics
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
// Steps: stop Kafka, enroll (202, then active: committed, publish pending), kill -9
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
// neither hang nor lose the change. Every call that starts a workflow answers
// 202 at once (owner decision 2026-12-28), so a dead worker only keeps the
// status read at its in-between state.
//
// Enroll answers 202 {id, status: pending} with a Location; the status read
// says pending while the workflow is queued, and the same Idempotency-Key
// answers the same id. Withdraw answers 202 {status: withdrawing}; the status
// read says withdrawing and the row is still active. Archive answers 202 with
// a Location. Once the worker is back each status read reaches its final
// state.
//
// Steps: enroll the student in a second course; kill -9 the orchestrator (no
// worker polls the course flow queue); POST /enrollments with a key twice;
// POST /enrollments/{id}/withdraw for the second course; POST
// /courses/{id}/archive of a third; start the orchestrator; poll the
// Locations.
//
// Assertions: both enroll requests answer 202 pending with the same id within
// a margin and no enrollment row exists yet; the withdraw answers 202 and the
// enrollment reads withdrawing while the row is still active; the archive
// answers 202 and the course is not archived yet; afterwards the enrollment
// reads active (one row, one student_enrolled event), the second enrollment
// is withdrawn and the third course archived.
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

	// Nothing waits for a workflow any more: each answer comes at once.
	const margin = 4 * time.Second
	key := uuid.NewString()
	var enrolled uuid.UUID
	for i := range 2 {
		began := time.Now()
		r, err := s.StartEnroll(student, course, key)
		took := time.Since(began)
		if err != nil || r.HTTP != http.StatusAccepted || r.Status != "pending" {
			t.Fatalf("enroll %d with the worker dead: %+v (err %v) after %s, want 202 pending", i+1, r, err, took.Round(time.Millisecond))
		}
		if i == 0 {
			enrolled = r.ID
		} else if r.ID != enrolled {
			t.Errorf("enroll %d with the same key named %s, want the same id %s", i+1, r.ID, enrolled)
		}
		if took > margin {
			t.Errorf("enroll %d answered after %s with the worker dead, want within %s", i+1, took.Round(time.Millisecond), margin)
		}
		t.Logf("F7: enroll %d answered 202 pending after %s", i+1, took.Round(time.Millisecond))
	}
	if st, err := s.EnrollmentStatus(student, enrolled); err != nil || st.HTTP != http.StatusOK || st.Status != "pending" {
		t.Errorf("the status read while the enroll is queued: %+v (err %v), want 200 pending", st, err)
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != 0 {
		t.Fatalf("%d enrollment rows while no worker runs, want 0", n)
	}

	began := time.Now()
	wd, err := s.StartWithdraw(student, leaving)
	took := time.Since(began)
	if err != nil {
		t.Fatalf("withdraw with the worker dead: %v after %s, want a 202 answer, not a hang", err, took.Round(time.Second))
	}
	if loc, err := harness.Accepted(wd); err != nil || loc != "/api/v1/enrollments/"+leaving.String() {
		t.Fatalf("withdraw with the worker dead: Location %q (%v), want 202 naming GET /enrollments/%s", loc, err, leaving)
	}
	if took > margin {
		t.Errorf("the withdraw's 202 took %s, want within %s", took.Round(time.Second), margin)
	}
	if st, err := s.EnrollmentStatus(student, leaving); err != nil || st.Status != "withdrawing" {
		t.Errorf("the enrollment reads %+v (err %v) while its withdraw is queued, want withdrawing", st, err)
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE id = ? AND withdrawn_at IS NULL`, leaving); n != 1 {
		t.Errorf("the enrollment row is withdrawn while no worker runs the withdraw")
	}

	began = time.Now()
	arch, err := harness.DoFull("POST", s.CourseURL+"/api/v1/courses/"+toArchive.ID.String()+"/archive", inst.Token, nil, nil)
	if err != nil {
		t.Fatalf("archive with the worker dead: %v", err)
	}
	if loc, err := harness.Accepted(arch); err != nil || loc != "/api/v1/courses/"+toArchive.ID.String() {
		t.Fatalf("archive with the worker dead: Location %q (%v), want 202 naming GET /courses/{id} (the run is only started)", loc, err)
	}
	if took := time.Since(began); took > margin {
		t.Errorf("the archive's 202 took %s with the worker dead, want it independent of the worker", took.Round(time.Millisecond))
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.courses WHERE id = ? AND archived_at IS NOT NULL`, toArchive.ID); n != 0 {
		t.Errorf("the course is archived while no worker runs the archive")
	}
	t.Logf("F7: withdraw answered 202 after %s", took.Round(time.Millisecond))

	s.Start(t, harness.OrchestratorWorker)
	restarted = true
	s.WaitEnrollment(t, student, enrolled, "active")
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
	if len(rows) != 1 || rows[0] != enrolled.String() {
		t.Fatalf("enrollment rows %v, want exactly the answered id %s", rows, enrolled)
	}
	// The event reaches the topic a moment after the system settles: poll, then
	// check that it is exactly one.
	harness.Eventually(t, time.Minute, "the queued enrollment's event on its topic", func() error {
		if n := len(eventsOf(t, s, "enrollment.student_enrolled", "enrollment_id", enrolled.String())); n != 1 {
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
// refused (202, then the status read is rejected with reason course_full) and
// no row is written.
//
// Assertions: after one enrollment and one rejected enrollment (course_full),
// on the orchestrator's /metrics workflow_failed_total did not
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
	if err != nil || !r.Rejected("course_full") {
		t.Fatalf("the second student's enrollment ended %+v (err %v), want 202 then rejected course_full", r, err)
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
// Assertions: the same Idempotency-Key sent twice answers 202 both times with
// the same enrollment id and the same Location (the id is derived from the
// student, the course and the key, and names the workflow, so the second
// request joins the first run), the status read turns active, one enrollment
// row exists, and exactly one student_enrolled event is on the topic. A
// request with a different key for the same student and course answers 202
// with another id, and its status read ends rejected with reason
// already_enrolled; it adds no row and no event.
func TestE2E_F4_RepeatedRequestMakesOneEnrollmentAndOneEvent(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	student := s.NewStudent(t)
	course := s.PublishedCourse(t, inst, 1)
	s.WaitSettled(t, time.Minute)

	key := uuid.NewString()
	first, err := s.TryEnroll(student, course, key)
	if err != nil || !first.Active() {
		t.Fatalf("first request: %+v (err %v), want 202 then active", first, err)
	}
	if first.Location != "/api/v1/enrollments/"+first.ID.String() {
		t.Errorf("the 202's Location is %q, want /api/v1/enrollments/%s", first.Location, first.ID)
	}
	second, err := s.TryEnroll(student, course, key)
	if err != nil || !second.Active() || second.ID != first.ID || second.Location != first.Location {
		t.Fatalf("repeated request: %+v (err %v), want 202 naming the same enrollment %s, active", second, err, first.ID)
	}

	other, err := s.TryEnroll(student, course, "")
	if err != nil || !other.Rejected("already_enrolled") || other.ID == first.ID {
		t.Fatalf("a new request for the same student and course: %+v (err %v), want 202 with a new id, then rejected already_enrolled", other, err)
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
			// TryEnroll polls the 202's Location until the enroll is decided.
			r, err := s.TryEnroll(u, course, "")
			if err != nil || !r.Active() {
				results[i].err = fmt.Errorf("enroll %d: %+v (err %v), want 202 then active", i, r, err)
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
			// 202, then the status read turns withdrawn.
			if st, err := s.TryWithdraw(u, results[i].id); err != nil {
				fail(fmt.Errorf("withdrawal %d ended as %+v (err %v), want withdrawn", i, st, err))
				return
			}
			if i%4 == 0 {
				if r, err := s.TryEnroll(u, course, ""); err != nil || !r.Active() {
					fail(fmt.Errorf("re-enroll %d: %+v (err %v), want 202 then active", i, r, err))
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
// answers 202 and its status read turns active, leaving one row and exactly one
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
	if err != nil || !r.Active() {
		t.Fatalf("a student's POST /enrollments = %+v (err %v), want 202 then active", r, err)
	}
	s.WaitSettled(t, time.Minute)
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != 1 {
		t.Errorf("%d enrollment rows after the student's request, want 1", n)
	}
	if rows := eventsOf(t, s, "enrollment.student_enrolled", "course_id", course.ID.String()); len(rows) != 1 {
		t.Errorf("%d student_enrolled events after the student's request, want 1", len(rows))
	}
}

// TestE2E_F11_EnrollmentStatusLifecycle: POST /enrollments answers 202 at once
// with {id, course_id, status: pending} and a Location naming GET
// /enrollments/{id}, the status read. The read says pending while the
// workflow runs and then active, or rejected with a reason. A refusal writes
// no row, and the same key always names the same id and the same outcome.
//
// Steps: kill -9 the orchestrator so the workflow stays queued; enroll; read
// the Location as the student, as another student, and the student's list;
// send the same key again; start the worker; poll the Location. Separately a
// one-seat course: a second student's enrollment is rejected, and the same key
// is sent again.
//
// Assertions:
//   - The 202 body is {id, course_id, status: pending}; the Location is
//     /api/v1/enrollments/{id}. The read says pending and the student's list
//     shows nothing yet. Another student reads 404 (an id is never confirmed to
//     anyone but its student), as does an unknown id.
//   - The same key answers 202 with the same id while it is queued.
//   - With the worker back the read turns active; another student still
//     reads 404.
//   - The student who loses the last seat gets 202, then the read says
//     rejected with reason course_full and a message. The same key answers
//     the same id and the same rejection; no row, and the seats taken stay 1.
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
	if err != nil {
		t.Fatal(err)
	}
	loc, err := harness.Accepted(resp)
	if err != nil {
		t.Fatalf("enroll: %v", err)
	}
	var accepted struct {
		ID       string `json:"id"`
		CourseID string `json:"course_id"`
		Status   string `json:"status"`
	}
	_ = json.Unmarshal(resp.Body, &accepted)
	id, perr := uuid.Parse(accepted.ID)
	if perr != nil || accepted.CourseID != course.ID.String() || accepted.Status != "pending" {
		t.Fatalf("the 202 body = %s, want {id, course_id, status: pending}", resp.Body)
	}
	if loc != "/api/v1/enrollments/"+id.String() {
		t.Errorf("the Location is %q, want /api/v1/enrollments/%s", loc, id)
	}
	if st, err := s.EnrollmentStatus(owner, id); err != nil || st.HTTP != http.StatusOK || st.Status != "pending" {
		t.Errorf("owner reads %+v (err %v) while the workflow is queued, want 200 pending", st, err)
	}
	if st, err := s.EnrollmentStatus(other, id); err != nil || st.HTTP != http.StatusNotFound {
		t.Errorf("another student reads %+v (err %v) of the pending enrollment, want 404", st, err)
	}
	raw := mustGet(t, s.CourseURL+"/api/v1/enrollments", owner.Token)
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(raw, &list); err != nil || len(list.Items) != 0 {
		t.Errorf("the student's enrollments while the workflow is queued: %s (err %v), want none", raw, err)
	}
	again, err := s.StartEnroll(owner, course, key["Idempotency-Key"])
	if err != nil || again.HTTP != http.StatusAccepted || again.ID != id || again.Location != loc {
		t.Errorf("the same key while queued: %+v (err %v), want 202 with the same id %s", again, err, id)
	}

	s.Start(t, harness.OrchestratorWorker)
	restarted = true
	s.WaitEnrollment(t, owner, id, "active")
	if st, err := s.EnrollmentStatus(other, id); err != nil || st.HTTP != http.StatusNotFound {
		t.Errorf("another student reads %+v (err %v) of the enrollment, want 404", st, err)
	}
	if st, err := s.EnrollmentStatus(owner, uuid.New()); err != nil || st.HTTP != http.StatusNotFound {
		t.Errorf("an unknown id reads %+v (err %v), want 404", st, err)
	}

	// The last seat goes to the first; the second request is rejected.
	s.Enroll(t, owner, oneSeat)
	loserKey := uuid.NewString()
	var lostID uuid.UUID
	for i := range 2 {
		lost, err := s.TryEnroll(loser, oneSeat, loserKey)
		if err != nil || !lost.Rejected("course_full") || lost.Message == "" {
			t.Fatalf("the losing student's request %d: %+v (err %v), want 202 then rejected course_full with a message", i+1, lost, err)
		}
		if i == 0 {
			lostID = lost.ID
		} else if lost.ID != lostID {
			t.Errorf("the same key named %s, want the same id %s", lost.ID, lostID)
		}
	}
	if n := activeEnrollments(t, s, oneSeat.ID); n != 1 {
		t.Errorf("seats taken = %d, want 1", n)
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, oneSeat.ID); n != 1 {
		t.Errorf("%d enrollment rows for the one-seat course, want 1", n)
	}
}

// TestE2E_F12_AcceptedCallsNameTheirStatusRead pins the async contract (owner
// decision 2026-12-28) on every call that starts a workflow: it answers 202 at
// once, the body names the thing being changed and its status, and the
// Location header names the status read. The status read answers 200 with
// the current state until it is final.
//
// Assertions, call by call:
//   - publish: 202, Location /courses/{id}/publish-status.
//   - enroll: 202 {id, course_id, status: pending}, Location
//     /enrollments/{id}; the read is 200 for the student and 404 for another.
//   - complete lesson: an ordinary lesson is 202 recorded with Location
//     /enrollments/{id}/progress, and progress lists it at once; the last
//     lesson is 202 completing, and progress turns course_completed (status
//     completed); the certificate is then in GET /certificates; a repeat of
//     the last lesson is 202 completed and issues no second certificate.
//   - withdraw: 202 {id, status: withdrawing}, Location /enrollments/{id};
//     the read turns withdrawn; a second withdraw is 409.
//   - remove: 202 {enrollment_id, course_id, student_id, status: withdrawing},
//     Location /courses/{id}/students/{studentId}; the read turns withdrawn.
//   - archive: 202, Location /courses/{id}; the owner view turns archived.
//     unarchive: 202 {status: unarchiving}, Location /courses/{id}; the owner
//     view turns archived false. delete: 202, Location /courses/{id}; the
//     read turns 404.
//   - category delete: 202 {id, status: deleting}, Location
//     /admin/categories/{id}; the read turns deleted; a second delete is 404.
//   - role change: 202 {user_id, request_id, status: pending}, Location
//     /admin/users/{id}/role-changes/{requestId}; the read turns completed
//     with the new role and status; the same request under another user's id
//     is 404, a malformed request id 400; the same change again is a no-op 200
//     with no Location.
//   - verify-email confirm: 202 {status: activating} with no Location (checked
//     by every signup of the harness); the login is retried until 200.
func TestE2E_F12_AcceptedCallsNameTheirStatusRead(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	adminToken := s.AdminToken(t)
	inst := s.NewInstructor(t)
	stu, stu2, other := s.NewStudentNamed(t, "Async One"), s.NewStudentNamed(t, "Async Two"), s.NewStudentNamed(t, "Async Other")
	C := s.CourseURL + "/api/v1"
	locationIs := func(what string, res *harness.Response, want string) {
		t.Helper()
		loc, err := harness.Accepted(res)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if loc != want {
			t.Errorf("%s: Location %q, want %q", what, loc, want)
		}
	}
	bodyOf := func(res *harness.Response) map[string]any {
		m := map[string]any{}
		_ = json.Unmarshal(res.Body, &m)
		return m
	}

	// publish
	course := s.NewCourse(t, inst, 2, 0)
	res, err := harness.DoFull("POST", C+"/courses/"+course.ID.String()+"/publish", inst.Token, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	locationIs("publish", res, "/api/v1/courses/"+course.ID.String()+"/publish-status")
	s.WaitPublished(t, inst, course)

	// enroll
	r, err := s.StartEnroll(stu, course, "")
	if err != nil || r.HTTP != http.StatusAccepted || r.Status != "pending" {
		t.Fatalf("enroll: %+v (err %v), want 202 pending", r, err)
	}
	if r.Location != "/api/v1/enrollments/"+r.ID.String() {
		t.Errorf("enroll: Location %q, want /api/v1/enrollments/%s", r.Location, r.ID)
	}
	if st, err := s.EnrollmentStatus(other, r.ID); err != nil || st.HTTP != http.StatusNotFound {
		t.Errorf("another student reads the enrollment: %+v (err %v), want 404", st, err)
	}
	enr := r.ID
	s.WaitEnrollment(t, stu, enr, "active")

	// complete lesson: ordinary, last, repeat
	first, err := s.TryCompleteLesson(stu, enr, course.LessonKeys[0])
	if err != nil || first.HTTP != http.StatusAccepted || first.Status != "recorded" {
		t.Fatalf("complete lesson 1: %+v (err %v), want 202 recorded", first, err)
	}
	if first.Location != "/api/v1/enrollments/"+enr.String()+"/progress" {
		t.Errorf("complete lesson 1: Location %q, want the progress read", first.Location)
	}
	if p, err := s.ReadProgress(stu, enr); err != nil || !p.Has(course.LessonKeys[0]) || p.CourseCompleted || p.Status != "active" {
		t.Errorf("progress after lesson 1: %+v (err %v), want lesson 1 listed, active, not completed", p, err)
	}
	last, err := s.TryCompleteLesson(stu, enr, course.LessonKeys[1])
	if err != nil || last.HTTP != http.StatusAccepted || last.Status != "completing" {
		t.Fatalf("complete the last lesson: %+v (err %v), want 202 completing", last, err)
	}
	if p, err := s.AwaitCourseCompleted(stu, enr, harness.StatusTimeout); err != nil || p.Status != "completed" {
		t.Fatalf("progress after the last lesson: %+v (err %v), want course_completed, status completed", p, err)
	}
	if certs := s.Certificates(t, stu); len(certs) != 1 {
		t.Errorf("%d certificates after the completion, want 1", len(certs))
	}
	again, err := s.TryCompleteLesson(stu, enr, course.LessonKeys[1])
	if err != nil || again.HTTP != http.StatusAccepted || again.Status != "completed" {
		t.Errorf("the last lesson again: %+v (err %v), want 202 completed", again, err)
	}
	if certs := s.Certificates(t, stu); len(certs) != 1 {
		t.Errorf("%d certificates after a repeat, want 1", len(certs))
	}

	// withdraw
	small := s.PublishedCourse(t, inst, 1)
	leave := s.Enroll(t, stu, small)
	res, err = s.StartWithdraw(stu, leave)
	if err != nil {
		t.Fatal(err)
	}
	locationIs("withdraw", res, "/api/v1/enrollments/"+leave.String())
	if b := bodyOf(res); b["id"] != leave.String() || b["status"] != "withdrawing" {
		t.Errorf("withdraw: body %s, want {id, status: withdrawing}", res.Body)
	}
	s.WaitEnrollment(t, stu, leave, "withdrawn")
	if res, err := s.StartWithdraw(stu, leave); err != nil || res.Status != http.StatusConflict {
		t.Errorf("a second withdraw: %+v (err %v), want 409", res, err)
	}

	// remove
	s.Enroll(t, stu2, small)
	res, err = s.StartRemoveStudent(inst, small, stu2.ID)
	if err != nil {
		t.Fatal(err)
	}
	studentAt := "/api/v1/courses/" + small.ID.String() + "/students/" + stu2.ID.String()
	locationIs("remove", res, studentAt)
	if b := bodyOf(res); b["course_id"] != small.ID.String() || b["student_id"] != stu2.ID.String() || b["status"] != "withdrawing" || b["enrollment_id"] == nil {
		t.Errorf("remove: body %s, want {enrollment_id, course_id, student_id, status: withdrawing}", res.Body)
	}
	if st, err := harness.PollJSON(s.CourseURL+studentAt, inst.Token, harness.StatusTimeout, func(v harness.StudentStatus) bool {
		return v.Status == "withdrawn"
	}); err != nil {
		t.Errorf("the removal's status read: %+v (err %v), want withdrawn", st, err)
	}

	// archive, unarchive, delete
	courseAt := "/api/v1/courses/" + small.ID.String()
	res, err = harness.DoFull("POST", s.CourseURL+courseAt+"/archive", inst.Token, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	locationIs("archive", res, courseAt)
	if v, err := harness.PollJSON(s.CourseURL+courseAt, inst.Token, harness.StatusTimeout, func(v harness.OwnerCourse) bool {
		return v.Course.Archived
	}); err != nil {
		t.Fatalf("the archive's status read: %+v (err %v), want archived", v, err)
	}
	harness.Eventually(t, time.Minute, "the unarchive to be accepted (409 while the archive run holds the course)", func() error {
		if res, err = s.StartUnarchive(inst, small); err != nil {
			return err
		}
		_, err := harness.Accepted(res)
		return err
	})
	locationIs("unarchive", res, courseAt)
	if b := bodyOf(res); b["status"] != "unarchiving" {
		t.Errorf("unarchive: body %s, want status unarchiving", res.Body)
	}
	if err := s.AwaitUnarchived(inst, courseAt); err != nil {
		t.Errorf("the unarchive's status read: %v", err)
	}
	doomed := s.PublishedCourse(t, inst, 1)
	doomedAt := "/api/v1/courses/" + doomed.ID.String()
	res, err = harness.DoFull("DELETE", s.CourseURL+doomedAt, inst.Token, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	locationIs("delete", res, doomedAt)
	harness.Eventually(t, harness.StatusTimeout, "the delete's status read to answer 404", func() error {
		code, raw, err := harness.Do("GET", s.CourseURL+doomedAt, inst.Token, nil)
		if err != nil || code != http.StatusNotFound {
			return harness.Errf("HTTP %d %s (err %v)", code, raw, err)
		}
		return nil
	})

	// category delete
	code, raw, err := harness.Do("POST", C+"/admin/categories", adminToken, map[string]string{"name": "F12 " + uuid.NewString()[:8]})
	if err != nil || code != http.StatusCreated {
		t.Fatalf("create a category: HTTP %d %s (err %v)", code, raw, err)
	}
	var cat struct{ ID string }
	_ = json.Unmarshal(raw, &cat)
	res, err = s.StartDeleteCategory(adminToken, cat.ID)
	if err != nil {
		t.Fatal(err)
	}
	categoryAt := "/api/v1/admin/categories/" + cat.ID
	locationIs("category delete", res, categoryAt)
	if b := bodyOf(res); b["id"] != cat.ID || b["status"] != "deleting" {
		t.Errorf("category delete: body %s, want {id, status: deleting}", res.Body)
	}
	if v, err := harness.PollJSON(s.CourseURL+categoryAt, adminToken, harness.StatusTimeout, func(v harness.CategoryStatus) bool {
		return v.Status == "deleted"
	}); err != nil {
		t.Errorf("the category delete's status read: %+v (err %v), want deleted", v, err)
	}
	if res, err := s.StartDeleteCategory(adminToken, cat.ID); err != nil || res.Status != http.StatusNotFound {
		t.Errorf("a second category delete: %+v (err %v), want 404", res, err)
	}

	// role change
	user := s.NewStudentNamed(t, "Async Promoted")
	res, err = s.StartRoleChange(adminToken, user.ID, "instructor", "active")
	if err != nil {
		t.Fatal(err)
	}
	var accepted struct {
		UserID    string `json:"user_id"`
		RequestID string `json:"request_id"`
		Status    string `json:"status"`
	}
	_ = json.Unmarshal(res.Body, &accepted)
	if accepted.UserID != user.ID.String() || accepted.Status != "pending" {
		t.Errorf("role change: body %s, want {user_id, request_id, status: pending}", res.Body)
	}
	roleAt := "/api/v1/admin/users/" + user.ID.String() + "/role-changes/" + accepted.RequestID
	locationIs("role change", res, roleAt)
	if v, err := harness.PollJSON(s.IdentityURL+roleAt, adminToken, harness.StatusTimeout, func(v harness.RoleChangeStatus) bool {
		return v.Status != "pending"
	}); err != nil || v.Status != "completed" || v.Role != "instructor" || v.UserStatus != "active" {
		t.Errorf("the role change's status read: %+v (err %v), want completed instructor/active", v, err)
	}
	if code, raw, _ := harness.Do("GET", s.IdentityURL+"/api/v1/admin/users/"+other.ID.String()+"/role-changes/"+accepted.RequestID, adminToken, nil); code != http.StatusNotFound {
		t.Errorf("the request under another user's id: HTTP %d %s, want 404", code, raw)
	}
	if code, raw, _ := harness.Do("GET", s.IdentityURL+"/api/v1/admin/users/"+user.ID.String()+"/role-changes/x", adminToken, nil); code != http.StatusBadRequest {
		t.Errorf("a malformed request id: HTTP %d %s, want 400", code, raw)
	}
	if res, err := s.StartRoleChange(adminToken, user.ID, "instructor", "active"); err != nil || res.Status != http.StatusOK || res.Header.Get("Location") != "" {
		t.Errorf("the same change again: %+v (err %v), want a no-op 200 with no Location", res, err)
	}
}
