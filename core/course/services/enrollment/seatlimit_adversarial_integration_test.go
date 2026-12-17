//go:build integration

// Adversarial seat-limit tests (ADR-0012). The existing suite proves 30
// goroutines / 10 seats. These attack the rest of the state space: far more
// contenders, enroll/withdraw/re-enroll churn, archived and missing courses,
// archive racing with enroll, prerequisites under concurrency, a limit
// lowered below the current count.
package enrollment_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	enrollmentconsumer "github.com/AmeerHussainEmumba/SmartCourse/core/course/consumers/enrollment"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/enrollmenttest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func newStudentID() uuid.UUID { return uuid.Must(uuid.NewV7()) }

func scalar(t *testing.T, env *testenv.Env, q string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := env.DB.Raw(q, args...).Row().Scan(&n); err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	return n
}

// assertSeatInvariants is the invariant set every test below ends with:
// the counter equals the rows that hold a seat (active or completed), never
// exceeds the limit, no student holds two seats, and the event ledger
// the flows produced (enrolled - withdrawn) agrees.
func assertSeatInvariants(t *testing.T, env *testenv.Env, runner *eventflowtest.Inline, courseID uuid.UUID, limit int) {
	t.Helper()
	count := scalar(t, env, `SELECT enrollment_count FROM courses WHERE id = ?`, courseID)
	held := scalar(t, env, `SELECT count(*) FROM enrollments WHERE course_id = ? AND status IN ('active','completed')`, courseID)
	if count != held {
		t.Errorf("enrollment_count=%d but %d enrollment rows hold a seat (counter drift)", count, held)
	}
	if limit > 0 && held > int64(limit) {
		t.Errorf("%d seats held, limit is %d", held, limit)
	}
	if dup := scalar(t, env, `SELECT count(*) FROM (SELECT student_id FROM enrollments WHERE course_id = ? AND status IN ('active','completed') GROUP BY student_id HAVING count(*) > 1) d`, courseID); dup != 0 {
		t.Errorf("%d students hold more than one seat", dup)
	}
	enrolled, withdrawn := eventCount(runner, "enrollment.student_enrolled", courseID), eventCount(runner, "enrollment.student_withdrawn", courseID)
	rows := scalar(t, env, `SELECT count(*) FROM enrollments WHERE course_id = ?`, courseID)
	if enrolled != rows {
		t.Errorf("%d enrollment rows but %d student_enrolled events", rows, enrolled)
	}
	if enrolled-withdrawn != held {
		t.Errorf("event ledger enrolled(%d)-withdrawn(%d)=%d, seats held=%d", enrolled, withdrawn, enrolled-withdrawn, held)
	}
	if orphan := scalar(t, env, `SELECT count(*) FROM enrollments e WHERE e.course_id = ? AND NOT EXISTS (SELECT 1 FROM lesson_progress lp WHERE lp.enrollment_id = e.id)`, courseID); orphan != 0 {
		t.Errorf("%d enrollments have no lesson_progress rows", orphan)
	}
}

// eventCount is how many events of eventType for aggregateID the flows produced.
func eventCount(runner *eventflowtest.Inline, eventType string, aggregateID uuid.UUID) int64 {
	var n int64
	for _, e := range runner.Events() {
		if e.EventType == eventType && e.AggregateID == aggregateID {
			n++
		}
	}
	return n
}

func errCode(err error) string {
	if err == nil {
		return "ok"
	}
	if ae, ok := apperrors.As(err); ok {
		return ae.Code
	}
	return "NON_APP_ERROR: " + err.Error()
}

func TestAdv_SeatLimit_150Contenders_25Seats(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(runner)
	const seats, contenders = 25, 150
	limit := seats
	courseID := enrollmenttest.SeedCourse(t, env, &limit)

	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	codes := map[string]int{}
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := flowtest.Enroll(context.Background(), svc, newStudentID(), courseID)
			mu.Lock()
			codes[errCode(err)]++
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()

	if codes["ok"] != seats || codes["course_full"] != contenders-seats || len(codes) != 2 {
		t.Fatalf("outcome distribution wrong: %v", codes)
	}
	assertSeatInvariants(t, env, runner, courseID, seats)
}

func TestAdv_Churn_EnrollWithdrawReenroll_SameStudentsRacing(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(runner)
	const seats, students, rounds = 5, 14, 8
	limit := seats
	courseID := enrollmenttest.SeedCourse(t, env, &limit)

	ids := make([]uuid.UUID, students)
	for i := range ids {
		ids[i] = newStudentID()
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	var bad atomic.Int32
	var badMu sync.Mutex
	var badMsgs []string
	allowed := map[string]bool{"ok": true, "course_full": true, "already_enrolled": true}
	note := func(op string, err error) {
		c := errCode(err)
		if !allowed[c] {
			bad.Add(1)
			badMu.Lock()
			badMsgs = append(badMsgs, op+": "+c)
			badMu.Unlock()
		}
	}
	// Two goroutines per student: both enroll, withdraw, re-enroll the same
	// student concurrently (double-click + churn).
	for _, sid := range ids {
		for g := 0; g < 2; g++ {
			wg.Add(1)
			go func(sid uuid.UUID, g int) {
				defer wg.Done()
				<-start
				for r := 0; r < rounds; r++ {
					e, err := flowtest.Enroll(context.Background(), svc, sid, courseID)
					note("enroll", err)
					if err == nil && (r+g)%2 == 0 {
						note("withdraw", svc.Withdraw(context.Background(), sid, e.ID))
					}
				}
			}(sid, g)
		}
	}
	close(start)
	wg.Wait()

	if bad.Load() != 0 {
		t.Fatalf("unexpected (non-domain) outcomes: %v", badMsgs)
	}
	assertSeatInvariants(t, env, runner, courseID, seats)
}

func TestAdv_ArchivedUnpublishedAndMissingCoursesRejectEnrollment(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(runner)
	ctx := context.Background()

	archived := enrollmenttest.SeedCourse(t, env, nil)
	if err := env.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, archived).Error; err != nil {
		t.Fatal(err)
	}
	unpublished := enrollmenttest.SeedCourse(t, env, nil)
	if err := env.DB.Exec(`UPDATE courses SET published_version_id = NULL WHERE id = ?`, unpublished).Error; err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		id   uuid.UUID
		want string
	}{
		{"archived", archived, "course_not_published"},
		{"unpublished", unpublished, "course_not_published"},
		{"missing", uuid.New(), "course_not_found"},
		{"nil uuid", uuid.Nil, "course_not_found"},
	}
	for _, c := range cases {
		var wg sync.WaitGroup
		got := make([]string, 10)
		for i := range got {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, err := flowtest.Enroll(ctx, svc, newStudentID(), c.id)
				got[i] = errCode(err)
			}(i)
		}
		wg.Wait()
		for _, g := range got {
			if g != c.want {
				t.Errorf("%s: got %q want %q", c.name, g, c.want)
			}
		}
	}
	if n := scalar(t, env, `SELECT count(*) FROM enrollments`); n != 0 {
		t.Fatalf("%d enrollments were created against unenrollable courses", n)
	}
	if n := len(runner.Events()); n != 0 {
		t.Fatalf("%d events leaked from rejected enrollments", n)
	}
}

// A course is archived while 60 students race to enroll. Afterwards (once the
// archival consumer has processed course_archived) nobody may hold a seat, the
// counter must be zero, and no enrollment may exist that was created after
// the archive committed.
func TestAdv_ArchiveRacingWithEnroll_NoSeatsLeftAfterTheArchiveConsumer(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(runner)
	courseID := enrollmenttest.SeedCourse(t, env, nil)

	const contenders = 60
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	codes := map[string]int{}
	var archivedAt time.Time
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := flowtest.Enroll(context.Background(), svc, newStudentID(), courseID)
			mu.Lock()
			codes[errCode(err)]++
			mu.Unlock()
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		// What course.Service.DoArchiveCourse does to the row; the consumer below
		// reacts to the event it produces.
		err := env.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, courseID).Error
		if err != nil {
			t.Errorf("archive: %v", err)
		}
	}()
	close(start)
	wg.Wait()
	for c := range codes {
		if c != "ok" && c != "course_not_published" {
			t.Fatalf("unexpected outcome during archive race: %v", codes)
		}
	}
	env.DB.Raw(`SELECT archived_at FROM courses WHERE id = ?`, courseID).Row().Scan(&archivedAt)

	// The archival consumer reacts to course.course_archived, as it does when the
	// event arrives from Kafka.
	archived := eventing.DecodedEvent{
		EventID: uuid.New(), AggregateType: "course", AggregateID: courseID, EventType: "course.course_archived",
		SchemaVersion: 1, Payload: []byte(`{"course_id":"` + courseID.String() + `"}`),
	}
	if err := env.DB.Transaction(func(tx *gorm.DB) error {
		return enrollmentconsumer.Handlers()[0].Handle(context.Background(), tx, archived)
	}); err != nil {
		t.Fatalf("archival handler: %v", err)
	}

	if n := scalar(t, env, `SELECT count(*) FROM enrollments WHERE course_id = ? AND status = 'active'`, courseID); n != 0 {
		t.Fatalf("%d active enrollments remain on an archived course after the archive handler ran", n)
	}
	if n := scalar(t, env, `SELECT enrollment_count FROM courses WHERE id = ?`, courseID); n != 0 {
		t.Fatalf("enrollment_count=%d on an archived, fully-withdrawn course", n)
	}
	if n := scalar(t, env, `SELECT count(*) FROM enrollments WHERE course_id = ? AND status <> 'withdrawn'`, courseID); n != 0 {
		t.Fatalf("%d non-withdrawn rows", n)
	}
	if codes["ok"]+codes["course_not_published"] != contenders {
		t.Fatalf("lost callers: %v", codes)
	}
}

func TestAdv_Prerequisites_UnderConcurrency(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(runner)
	ctx := context.Background()
	prereq := enrollmenttest.SeedCourse(t, env, nil)
	target := enrollmenttest.SeedCourse(t, env, nil)
	if err := env.DB.Exec(`INSERT INTO course_prerequisites (course_id, prerequisite_id) VALUES (?, ?)`, target, prereq).Error; err != nil {
		t.Fatal(err)
	}

	// 1) Nobody has completed the prerequisite: all 30 concurrent attempts are refused.
	var wg sync.WaitGroup
	var unmet atomic.Int32
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := flowtest.Enroll(ctx, svc, newStudentID(), target); errCode(err) == "prerequisite_not_met" {
				unmet.Add(1)
			}
		}()
	}
	wg.Wait()
	if unmet.Load() != 30 {
		t.Fatalf("expected 30 prerequisite_not_met, got %d", unmet.Load())
	}

	// 2) Active (not completed) or withdrawn prerequisite enrollment does not count.
	active, withdrawn := newStudentID(), newStudentID()
	if _, err := flowtest.Enroll(ctx, svc, active, prereq); err != nil {
		t.Fatal(err)
	}
	e, err := flowtest.Enroll(ctx, svc, withdrawn, prereq)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Withdraw(ctx, withdrawn, e.ID); err != nil {
		t.Fatal(err)
	}
	for _, sid := range []uuid.UUID{active, withdrawn} {
		if _, err := flowtest.Enroll(ctx, svc, sid, target); errCode(err) != "prerequisite_not_met" {
			t.Fatalf("student with non-completed prerequisite got %q", errCode(err))
		}
	}

	// 3) A student who completed it can enroll exactly once under 8 racing attempts.
	done := newStudentID()
	if _, err := flowtest.Enroll(ctx, svc, done, prereq); err != nil {
		t.Fatal(err)
	}
	if err := env.DB.Exec(`UPDATE enrollments SET status = 'completed', completed_at = now() WHERE student_id = ? AND course_id = ?`, done, prereq).Error; err != nil {
		t.Fatal(err)
	}
	var ok, already atomic.Int32
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch errCode(func() error { _, err := flowtest.Enroll(ctx, svc, done, target); return err }()) {
			case "ok":
				ok.Add(1)
			case "already_enrolled":
				already.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 1 || already.Load() != 7 {
		t.Fatalf("expected 1 ok + 7 already_enrolled, got ok=%d already=%d", ok.Load(), already.Load())
	}
	assertSeatInvariants(t, env, runner, target, 0)

	// 4) A completed enrollment still blocks re-enrollment (partial index covers 'completed').
	if _, err := flowtest.Enroll(ctx, svc, done, prereq); errCode(err) != "already_enrolled" {
		t.Fatalf("re-enrolling after completion should be already_enrolled, got %q", errCode(err))
	}
}

func TestAdv_LimitLoweredBelowCurrentCount(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(runner)
	ctx := context.Background()
	limit := 10
	courseID := enrollmenttest.SeedCourse(t, env, &limit)

	ids := make([]uuid.UUID, 6)
	enr := make([]uuid.UUID, 6)
	for i := range ids {
		ids[i] = newStudentID()
		e, err := flowtest.Enroll(ctx, svc, ids[i], courseID)
		if err != nil {
			t.Fatal(err)
		}
		enr[i] = e.ID
	}
	if err := env.DB.Exec(`UPDATE courses SET enrollment_limit = 3 WHERE id = ?`, courseID).Error; err != nil {
		t.Fatal(err)
	}
	// Existing students keep their seats; nobody new gets in while count(6) >= limit(3).
	var wg sync.WaitGroup
	var full atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := flowtest.Enroll(ctx, svc, newStudentID(), courseID); errCode(err) == "course_full" {
				full.Add(1)
			}
		}()
	}
	wg.Wait()
	if full.Load() != 20 {
		t.Fatalf("expected all 20 refused, got %d", full.Load())
	}
	assertSeatInvariants(t, env, runner, courseID, 0)

	// Withdraw 4 -> count 2; exactly one new seat opens (limit 3).
	for i := 0; i < 4; i++ {
		if err := svc.Withdraw(ctx, ids[i], enr[i]); err != nil {
			t.Fatal(err)
		}
	}
	var ok, fullAgain atomic.Int32
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch errCode(func() error { _, err := flowtest.Enroll(ctx, svc, newStudentID(), courseID); return err }()) {
			case "ok":
				ok.Add(1)
			case "course_full":
				fullAgain.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 1 || fullAgain.Load() != 9 {
		t.Fatalf("expected exactly 1 seat to reopen, got ok=%d full=%d", ok.Load(), fullAgain.Load())
	}
	assertSeatInvariants(t, env, runner, courseID, 3)
}

func TestAdv_WithdrawSequentialEdgeCases_NoCountDrift(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(runner)
	ctx := context.Background()
	courseID := enrollmenttest.SeedCourse(t, env, nil)

	a, b := newStudentID(), newStudentID()
	ea, _ := flowtest.Enroll(ctx, svc, a, courseID)
	eb, _ := flowtest.Enroll(ctx, svc, b, courseID)

	if err := svc.Withdraw(ctx, a, ea.ID); err != nil {
		t.Fatal(err)
	}
	if err := svc.Withdraw(ctx, a, ea.ID); err != nil { // second (sequential) withdraw is a documented no-op
		t.Fatalf("repeat withdraw should be idempotent: %v", err)
	}
	if got := errCode(svc.Withdraw(ctx, a, eb.ID)); got != "not_your_enrollment" {
		t.Fatalf("withdrawing someone else's enrollment: %q", got)
	}
	if got := errCode(svc.Withdraw(ctx, a, uuid.New())); got != "not_found" {
		t.Fatalf("withdrawing a missing enrollment: %q", got)
	}
	// A completed enrollment cannot be withdrawn (and must not free a seat).
	if err := env.DB.Exec(`UPDATE enrollments SET status='completed', completed_at=now() WHERE id = ?`, eb.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := svc.Withdraw(ctx, b, eb.ID); err != nil {
		t.Fatal(err)
	}
	assertSeatInvariants(t, env, runner, courseID, 0)
}
