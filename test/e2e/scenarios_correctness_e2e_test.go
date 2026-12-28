//go:build e2e

package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// Correctness scenarios E08 and E09 on the ten-binary harness. E08's repair is
// the twice-daily stats check (StatsCheckWorkflow, run by orchestrator-worker
// on the course queue); the harness starts it directly instead of waiting for
// its 07:00/19:00 Asia/Karachi schedule. The course schema stores no
// enrollment counter (seats are counted from active enrollments) and analytics
// stores no totals (figures are counted from its mirrors on read), so the
// drift a check can find is in analytics' mirror rows.

// TestE2E_E08_CounterDrift is E8, matrix row E08 (flow 21, the stats check).
//
// SLOW: about 7 minutes. The check sleeps 5 minutes (statsflow.RecheckAfter, a
// workflow timer) between its first check and the recheck whenever the first
// finds a difference, and the harness's real Temporal server cannot skip time.
//
// Steps:
//  1. Stack as E01. An instructor publishes a course; students A, B and C
//     enroll; C withdraws (one withdrawal mail). Wait until analytics shows
//     the owner's figures (2 active, 1 withdrawn, 3 enrollments) and every
//     mail has gone; take the mail baselines (Mailpit and
//     notification.deliveries).
//  2. Corrupt analytics' mirrors by hand (as the database owner): delete A's
//     enrollment_mirror row, flip B's to completed and C's to active, add an
//     extra row (an enrollment the owner never had), and mark the course
//     archived in course_mirror. Nothing goes through the API after this
//     point, so no ordinary event can repair anything.
//  3. Start StatsCheckWorkflow through the harness's Temporal client and wait
//     for it to complete.
//
// Assertions:
//   - After step 2 (with analytics' 10 s cache keys dropped) the dashboards
//     serve the corruption: the course's figures are 2 active (C and the
//     extra row), 1 completed (B), 0 withdrawn, and it is gone from the platform's live courses and the
//     popular list (proves the test changed what the services serve).
//   - The check completes, and the repair travelled as full-state resync
//     events on resync.events: a resync.enrollment_state for A, B and C and a
//     resync.course_state for the course.
//   - Afterwards the owner's dashboards are right again: the course's figures
//     are 3 enrollments, 2 active, 0 completed, 1 withdrawn; the platform
//     counts the course live again and the popular list shows 2 for it; the
//     mirror holds exactly A, B (active) and C (withdrawn) and no extra row;
//     course.enrollments still has 2 active rows.
//   - No mail was sent for a repaired row: Mailpit's messages and
//     notification.deliveries are unchanged (no second enrollment mail for A
//     or B, no second withdrawal mail for C).
func TestE2E_E08_CounterDrift(t *testing.T) {
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	a, b, c := s.NewStudentNamed(t, "Alice"), s.NewStudentNamed(t, "Bob"), s.NewStudentNamed(t, "Carol")
	course := s.PublishedCourse(t, inst, 1)
	enrA, enrB, enrC := s.Enroll(t, a, course), s.Enroll(t, b, course), s.Enroll(t, c, course)
	s.Withdraw(t, c, enrC)
	s.WaitSettled(t, time.Minute)
	admin := s.Login(t, s.AdminEmail())

	want := harness.CourseStats{TotalEnrollments: 3, ActiveEnrollments: 2}
	const wantWithdrawn = 1
	courseOK := func(cs harness.CourseStats) bool {
		return cs.TotalEnrollments == want.TotalEnrollments && cs.ActiveEnrollments == want.ActiveEnrollments && cs.Completions == 0 && cs.Withdrawn == wantWithdrawn
	}
	popularFor := func() int64 {
		for _, it := range s.PopularCourses(t, a) {
			if it.CourseID == course.ID.String() {
				return it.Enrollments
			}
		}
		return -1
	}
	harness.Eventually(t, time.Minute, "analytics to show the owner's figures and every mail to be sent", func() error {
		if cs := s.CourseStatsFor(t, inst, course); !courseOK(cs) {
			return harness.Errf("course stats %+v, want 3 enrollments, 2 active, 0 completed, 1 withdrawn", cs)
		}
		if n := s.MustCount(t, `SELECT count(*) FROM analytics.enrollment_mirror WHERE course_id = ? AND status = 'withdrawn'`, course.ID); n != wantWithdrawn {
			return harness.Errf("%d withdrawn mirror rows, want %d", n, wantWithdrawn)
		}
		if msgs, err := s.Mailpit.MessagesToWithSubject(c.Email, "has ended"); err != nil || len(msgs) != 1 {
			return harness.Errf("withdrawal mails to C: %d (err %v), want 1", len(msgs), err)
		}
		if n := s.MustCount(t, `SELECT count(*) FROM notification.deliveries WHERE status <> 'sent'`); n != 0 {
			return harness.Errf("%d deliveries not sent yet", n)
		}
		return nil
	})
	livePublished := s.PlatformStats(t, admin).TotalCoursesPublished
	if got := popularFor(); got != 2 {
		t.Fatalf("popular-courses shows %d for the course before the corruption, want 2", got)
	}
	mailsBefore := mailCount(t, s)
	deliveriesBefore := s.MustCount(t, `SELECT count(*) FROM notification.deliveries`)

	// Step 2: corrupt analytics' mirrors by hand.
	ghost := uuid.New()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`DELETE FROM analytics.enrollment_mirror WHERE enrollment_id = ?`, []any{enrA}},
		{`UPDATE analytics.enrollment_mirror SET status = 'completed', completed_at = now() WHERE enrollment_id = ?`, []any{enrB}},
		{`UPDATE analytics.enrollment_mirror SET status = 'active' WHERE enrollment_id = ?`, []any{enrC}},
		{`INSERT INTO analytics.enrollment_mirror (enrollment_id, course_id, student_id, status, enrolled_at, last_event_seq)
			VALUES (?, ?, ?, 'active', now(), 1)`, []any{ghost, course.ID, uuid.New()}},
		{`UPDATE analytics.course_mirror SET status = 'archived' WHERE course_id = ?`, []any{course.ID}},
	} {
		if res := s.DB().Exec(q.sql, q.args...); res.Error != nil || res.RowsAffected != 1 {
			t.Fatalf("corrupt (%s): %d rows (err %v), want 1", q.sql, res.RowsAffected, res.Error)
		}
	}
	// Drop analytics' 10 s cache so the next reads count the corrupted mirrors.
	ctx := context.Background()
	if err := s.Env.RDB.Del(ctx, "analytics:platform", "analytics:popular", "analytics:course:"+course.ID.String()).Err(); err != nil {
		t.Fatal(err)
	}
	// The mirror now holds B completed, C active and the extra row active.
	if cs := s.CourseStatsFor(t, inst, course); cs.ActiveEnrollments != 2 || cs.Completions != 1 || cs.TotalEnrollments != 3 || cs.Withdrawn != 0 {
		t.Fatalf("course stats after the corruption: %+v, want 3 enrollments, 2 active, 1 completed (the test did not change what is served)", cs)
	}
	if p := s.PlatformStats(t, admin); p.TotalCoursesPublished != livePublished-1 {
		t.Fatalf("platform after the corruption counts %d live courses, want %d (the course marked archived)", p.TotalCoursesPublished, livePublished-1)
	}
	if got := popularFor(); got != -1 {
		t.Fatalf("popular-courses still lists the archived course (%d)", got)
	}

	// Step 3: the stats check, now rather than at 07:00 or 19:00.
	started := time.Now()
	s.RunStatsCheck(t, 9*time.Minute)
	t.Logf("StatsCheckWorkflow completed after %s", time.Since(started).Round(time.Second))

	// The repair went out as full-state resync events.
	harness.Eventually(t, time.Minute, "resync events for the course on resync.events", func() error {
		recs, err := s.ReadTopic("resync.events")
		if err != nil {
			return err
		}
		resent := map[string]bool{}
		courseState := 0
		for _, r := range recs {
			env, _, err := r.Envelope()
			if err != nil {
				return err
			}
			switch env.GetEventType() {
			case "resync.enrollment_state":
				resent[env.GetAggregateId()] = true
			case "resync.course_state":
				if env.GetAggregateId() == course.ID.String() {
					courseState++
				}
			}
		}
		for name, id := range map[string]uuid.UUID{"A (deleted row)": enrA, "B (flipped to completed)": enrB, "C (flipped to active)": enrC} {
			if !resent[id.String()] {
				return harness.Errf("no resync.enrollment_state for %s %s (%d records on the topic)", name, id, len(recs))
			}
		}
		if courseState == 0 {
			return harness.Errf("no resync.course_state for the course")
		}
		return nil
	})

	// The owner's figures are back.
	harness.Eventually(t, time.Minute, "the dashboards to show the owner's figures again", func() error {
		if cs := s.CourseStatsFor(t, inst, course); !courseOK(cs) {
			return harness.Errf("course stats %+v, want 3 enrollments, 2 active, 0 completed, 1 withdrawn", cs)
		}
		if p := s.PlatformStats(t, admin); p.TotalCoursesPublished != livePublished {
			return harness.Errf("platform counts %d live courses, want %d", p.TotalCoursesPublished, livePublished)
		}
		if got := popularFor(); got != 2 {
			return harness.Errf("popular-courses shows %d for the course, want 2", got)
		}
		return nil
	})
	var rows []struct {
		EnrollmentID uuid.UUID
		Status       string
	}
	if err := s.DB().Raw(`SELECT enrollment_id, status FROM analytics.enrollment_mirror WHERE course_id = ? ORDER BY enrollment_id`, course.ID).Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	got := map[uuid.UUID]string{}
	for _, r := range rows {
		got[r.EnrollmentID] = r.Status
	}
	wantRows := map[uuid.UUID]string{enrA: "active", enrB: "active", enrC: "withdrawn"}
	if len(got) != len(wantRows) {
		t.Errorf("analytics.enrollment_mirror for the course: %v, want exactly %v (the extra row %s deleted)", got, wantRows, ghost)
	}
	for id, st := range wantRows {
		if got[id] != st {
			t.Errorf("enrollment %s in the mirror: %q, want %q", id, got[id], st)
		}
	}
	// The resync overwrites every column (PR #69 review): B is active again
	// and its corrupted completed_at is gone, so the average completion time
	// is not skewed.
	if n := s.MustCount(t, `SELECT count(*) FROM analytics.enrollment_mirror WHERE enrollment_id = ? AND completed_at IS NOT NULL`, enrB); n != 0 {
		t.Errorf("enrollment B still has the corrupted completed_at after the repair")
	}
	if n := s.MustCount(t, `SELECT count(*) FROM analytics.course_mirror WHERE course_id = ? AND status = 'live'`, course.ID); n != 1 {
		t.Errorf("course_mirror: the course is not live again (%d live rows)", n)
	}
	if n := activeEnrollments(t, s, course.ID); n != 2 {
		t.Errorf("%d active enrollments in course after the repair, want 2", n)
	}

	// No mail for a repaired row.
	s.WaitSettled(t, time.Minute)
	harness.Never(t, 5*time.Second, "no mail for the repaired rows", func() error {
		if n := mailCount(t, s); n != mailsBefore {
			return harness.Errf("Mailpit holds %d messages, %d before the repair", n, mailsBefore)
		}
		if n := s.MustCount(t, `SELECT count(*) FROM notification.deliveries`); n != deliveriesBefore {
			return harness.Errf("notification.deliveries has %d rows, %d before the repair", n, deliveriesBefore)
		}
		return nil
	})
}

// mailCount is the number of messages in Mailpit.
func mailCount(t testing.TB, s *harness.Stack) int {
	t.Helper()
	msgs, err := s.Mailpit.Messages()
	if err != nil {
		t.Fatalf("mailpit: %v", err)
	}
	return len(msgs)
}

// TestE2E_E09_EnrollmentUnderLoad is E9, matrix row E09 (Phase 3).
//
// Steps:
//  1. Stack as E01. Instructor publishes a course with enrollment_limit 25.
//  2. Register and log in 150 students in advance (outside the timed part).
//  3. Release 150 goroutines together (a start barrier) each doing
//     POST /enrollments for the course, each with its own Idempotency-Key and
//     its own client address, through the real course-api. Record each status
//     code and latency. Each answer is a 202 with the enrollment id; the
//     client polls its Location (GET /enrollments/{id}) until the enroll is
//     decided.
//
// Assertions:
//   - Every first answer is 202; none is a 5xx, a 429 or a timeout. Exactly
//     25 status reads end active; the other 125 end rejected with the reason
//     course_full, decided by the workflow step under the course row lock.
//   - course.enrollments has exactly 25 rows for the course, all active, one
//     per student (the partial unique index): a refusal writes no row.
//   - After the consumers drain, analytics shows 25 enrollments for the course
//     (not 150, not 24), the archive has exactly 25 StudentEnrolled events for
//     it, and Mailpit has exactly 25 enrollment mails, one to each winner.
//   - Backpressure is visible: sampled every 100 ms during the burst, the pending
//     publish workflows, the notification delivery queue or the consumer lag rose above
//     0, and all of them are back at 0 afterwards (and the worker's lag and
//     queue gauges read 0 once they refresh).
//   - Retrying a request with the same Idempotency-Key gets the same answer
//     (the key names the enrollment and its workflow): 202 with the same id,
//     read active for a winner and rejected course_full for a loser; no
//     second seat is taken.
//
// Ported to the nine-binary harness: Kafka only (the in-process transport and
// its subtest are gone); the backlog is the pending publish workflows in
// Temporal (there is no outbox); the delivery-queue and
// lag gauges are read from notification-worker and the consumer workers.
func TestE2E_E09_EnrollmentUnderLoad(t *testing.T) {
	const (
		students = 150
		seats    = 25
	)
	s := harness.Start(t, harness.Options{})
	inst := s.NewInstructor(t)
	course := s.NewCourse(t, inst, 1, seats)
	s.StartPublish(t, inst, course)
	s.WaitPublished(t, inst, course)
	users := s.NewStudents(t, students, 16)
	s.WaitSettled(t, 2*time.Minute)
	// The welcome mails of the 150 registrations are not part of the burst:
	// wait until every delivery so far is sent, so the queue the sampler sees
	// is the burst's.
	harness.Eventually(t, 3*time.Minute, "every earlier delivery to be sent", func() error {
		n, err := s.Count(`SELECT count(*) FROM notification.deliveries WHERE status <> 'sent'`)
		if err != nil || n != 0 {
			return harness.Errf("%d deliveries not sent yet (err %v)", n, err)
		}
		return nil
	})

	// Sample the pipeline while the burst runs.
	var peak struct {
		sync.Mutex
		backlog, queue, lag int64
	}
	stopSampling := make(chan struct{})
	var sampling sync.WaitGroup
	sampling.Add(1)
	go func() {
		defer sampling.Done()
		for {
			select {
			case <-stopSampling:
				return
			case <-time.After(100 * time.Millisecond):
			}
			backlog, _ := s.PublishesPending(t)
			queue, _ := s.Count(`SELECT count(*) FROM notification.deliveries WHERE status <> 'sent'`)
			var lag int64
			for _, g := range harness.ConsumerGroups {
				if l, err := s.ConsumerLag(g); err == nil {
					lag += l
				}
			}
			peak.Lock()
			peak.backlog, peak.queue, peak.lag = max(peak.backlog, backlog), max(peak.queue, queue), max(peak.lag, lag)
			peak.Unlock()
		}
	}()

	type result struct {
		status   int // the first answer
		elapsed  time.Duration
		key      string
		reqID    string
		err      error
		settled  time.Duration // from the start of the burst to the decision on the status read
		final    harness.EnrollResult
		settleEr error
	}
	results := make([]result, students)
	start := make(chan struct{})
	var burstStart time.Time
	var wg sync.WaitGroup
	for i, u := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			key := fmt.Sprintf("e2e-load-%d-%s", i, u.ID)
			began := time.Now()
			resp, err := harness.DoFull("POST", s.CourseURL+"/api/v1/enrollments", u.Token,
				map[string]string{"course_id": course.ID.String()}, map[string]string{"Idempotency-Key": key})
			r := result{elapsed: time.Since(began), key: key, err: err}
			if err == nil {
				r.status, r.reqID = resp.Status, resp.Header.Get("X-Request-Id")
				r.final = harness.EnrollResult{HTTP: resp.Status, Code: resp.ErrorCode()}
				var body struct {
					ID string `json:"id"`
				}
				if resp.Status == http.StatusAccepted && json.Unmarshal(resp.Body, &body) == nil {
					// The status read decides it.
					r.final.ID, _ = uuid.Parse(body.ID)
					var st harness.EnrollmentStatus
					st, r.settleEr = s.AwaitEnrollmentSettled(u, r.final.ID, harness.StatusTimeout)
					r.final.Status, r.final.Code = st.Status, st.Reason
				}
				r.settled = time.Since(burstStart)
			}
			results[i] = r
		}()
	}
	burstStart = time.Now()
	close(start)
	wg.Wait()
	burst := time.Since(burstStart)

	var created, full, other, pendingFirst int
	var latencies, settles []time.Duration
	var winners, losers []int
	for i, r := range results {
		latencies = append(latencies, r.elapsed)
		settles = append(settles, r.settled)
		if r.status == http.StatusAccepted {
			pendingFirst++
		}
		switch {
		case r.err != nil:
			t.Errorf("student %d: %v (a timeout or connection error)", i, r.err)
			other++
		case r.status != http.StatusAccepted:
			t.Errorf("student %d: HTTP %d %s, want 202", i, r.status, r.final.Code)
			other++
		case r.settleEr != nil:
			t.Errorf("student %d: the status read never decided: %v (last %+v)", i, r.settleEr, r.final)
			other++
		case r.final.Active():
			created++
			winners = append(winners, i)
		case r.final.Rejected("course_full"):
			full++
			losers = append(losers, i)
		default:
			t.Errorf("student %d: final state %+v, want active or rejected course_full", i, r.final)
			other++
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	sort.Slice(settles, func(i, j int) bool { return settles[i] < settles[j] })
	t.Logf("%d requests in %s: %d active, %d course_full, %d other (%d answered 202); 202 latency p50 %s p95 %s max %s; time to the decision on the status read p50 %s p95 %s max %s",
		students, burst.Round(time.Millisecond), created, full, other, pendingFirst,
		latencies[len(latencies)/2].Round(time.Millisecond), latencies[len(latencies)*95/100].Round(time.Millisecond), latencies[len(latencies)-1].Round(time.Millisecond),
		settles[len(settles)/2].Round(time.Millisecond), settles[len(settles)*95/100].Round(time.Millisecond), settles[len(settles)-1].Round(time.Millisecond))
	if created != seats || full != students-seats {
		t.Errorf("%d active and %d rejected course_full, want exactly %d and %d", created, full, seats, students-seats)
	}

	// Rows.
	if n := activeEnrollments(t, s, course.ID); n != seats {
		t.Errorf("active enrollment rows: %d, want %d", n, seats)
	}
	if n := s.MustCount(t, `SELECT count(DISTINCT student_id) FROM course.enrollments WHERE course_id = ?`, course.ID); n != seats {
		t.Errorf("distinct students with an enrollment row: %d, want %d", n, seats)
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != seats {
		t.Errorf("enrollment rows in total: %d, want %d", n, seats)
	}
	// Idempotency across the burst: a repeated key gets the same answer, for a
	// winner and for a loser alike, and takes no second seat.
	for _, i := range []int{firstOf(winners), firstOf(losers)} {
		if i < 0 {
			continue
		}
		r := results[i]
		again, err := s.TryEnroll(users[i], course, r.key)
		if err != nil || again.HTTP != r.final.HTTP || again.ID != r.final.ID || again.Status != r.final.Status || again.Code != r.final.Code {
			t.Errorf("retry of student %d's key: %+v (err %v), want the same answer %+v", i, again, err, r.final)
		}
	}
	if n := s.MustCount(t, `SELECT count(*) FROM course.enrollments WHERE course_id = ?`, course.ID); n != seats {
		t.Errorf("after the retries: %d enrollment rows, want %d", n, seats)
	}

	// Downstream: the events were consumed once each.
	var eventIDs []string
	harness.Eventually(t, time.Minute, "25 StudentEnrolled events on its topic", func() error {
		eventIDs = nil
		rows, err := s.EventRows()
		if err != nil {
			return err
		}
		for _, r := range rows {
			if r.EventType == "enrollment.student_enrolled" && r.Payload["course_id"] == course.ID.String() {
				eventIDs = append(eventIDs, r.EventID)
			}
		}
		if len(eventIDs) != seats {
			return harness.Errf("%d StudentEnrolled events for the course, want %d", len(eventIDs), seats)
		}
		return nil
	})
	s.WaitEventsSent(t, 2*time.Minute)
	harness.Eventually(t, 3*time.Minute, "analytics, the archive and Mailpit to show exactly 25", func() error {
		if cs := s.CourseStatsFor(t, inst, course); cs.TotalEnrollments != seats || cs.ActiveEnrollments != seats {
			return harness.Errf("course stats %+v, want total %d active %d", cs, seats, seats)
		}
		wantArchived := int64(seats)
		archived, err := s.Mongo.Count("events", bson.M{"_id": bson.M{"$in": eventIDs}})
		if err != nil || archived != wantArchived {
			return harness.Errf("archived StudentEnrolled events for the course: %d (err %v), want %d", archived, err, wantArchived)
		}
		for _, i := range winners {
			msgs, err := s.Mailpit.MessagesToWithSubject(users[i].Email, "enrolled")
			if err != nil || len(msgs) != 1 {
				return harness.Errf("winner %d has %d enrollment mails (err %v), want 1", i, len(msgs), err)
			}
		}
		return nil
	})
	s.WaitSettled(t, 2*time.Minute)
	harness.Never(t, 3*time.Second, "exactly 25 of each after the drain", func() error {
		if cs := s.CourseStatsFor(t, inst, course); cs.TotalEnrollments != seats {
			return harness.Errf("course stats %+v", cs)
		}
		n := 0
		for i := range users {
			msgs, err := s.Mailpit.MessagesToWithSubject(users[i].Email, "enrolled")
			if err != nil {
				return err
			}
			n += len(msgs)
		}
		if n != seats {
			return harness.Errf("%d enrollment mails across the %d students, want %d", n, students, seats)
		}
		return nil
	})
	for _, i := range losers {
		if msgs, _ := s.Mailpit.MessagesToWithSubject(users[i].Email, "enrolled"); len(msgs) != 0 {
			t.Errorf("a refused student (%d) got %d enrollment mails", i, len(msgs))
		}
	}
	if n := s.MustCount(t, `SELECT count(*) FROM notification.deliveries WHERE kind = 'enrollment_confirmation' AND status = 'sent'`); n != seats {
		t.Errorf("sent enrollment deliveries: %d, want %d", n, seats)
	}
	if fe, err := s.Mongo.Count("failed_events", nil); err != nil || fe != 0 {
		t.Errorf("failed_events holds %d documents (err %v), want 0", fe, err)
	}

	// Backpressure.
	close(stopSampling)
	sampling.Wait()
	peak.Lock()
	t.Logf("peak pending publishes %d, peak notification queue (unsent deliveries) %d, peak consumer lag %d", peak.backlog, peak.queue, peak.lag)
	if peak.backlog == 0 && peak.queue == 0 && peak.lag == 0 {
		t.Errorf("no backpressure was visible during the burst: the pending publishes, the delivery queue and the consumer lag never rose above 0 in 100 ms samples")
	}
	peak.Unlock()
	if backlog, _ := s.PublishesPending(t); backlog != 0 {
		t.Errorf("%d publish workflows still pending after the drain, want 0", backlog)
	}
	harness.Eventually(t, time.Minute, "the workers' lag and queue gauges to read 0", func() error {
		var got float64
		for _, name := range []string{harness.CourseWorker, harness.AnalyticsWorker, harness.NotificationWorker, harness.AuditWorker} {
			m, err := s.Metrics(name)
			if err != nil {
				return err
			}
			got += m.Sum("kafka_consumer_lag") + m.Sum("asynq_queue_depth") + m.Sum("asynq_retry_count")
		}
		if got != 0 {
			return harness.Errf("kafka_consumer_lag + asynq_queue_depth + asynq_retry_count over the workers = %v, want 0", got)
		}
		return nil
	})
}

// firstOf returns the first element of xs, or -1 when it is empty.
func firstOf(xs []int) int {
	if len(xs) == 0 {
		return -1
	}
	return xs[0]
}
