//go:build integration

// What this file checks, against real Postgres (RFC §18.2/§18.3): this is
// where ADR-0012 is actually proven, not just documented. Seat-limit
// correctness under real concurrency cannot be verified any other way — a
// sequential test passes whether or not the row lock exists; only N
// goroutines racing for the same seats can distinguish "correct" from
// "looks correct until the second real user." Run with
// `make test-integration`; see docs/guides/testing.md, "concurrency" tier.
package enrollment_test

import (
	"context"
	"sync"
	"testing"

	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/enrollmenttest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/google/uuid"
)

// TestEnroll_SeatLimit_NeverExceededUnderConcurrency is, per ADR-0012's own
// text, "the single most valuable test in the suite, because the failure
// it catches is invisible to functional testing." 30 distinct students
// race for 10 seats. Without the row lock in repository.go's
// lockCourseForEnrollment, this test is flaky-to-always-fails (every
// goroutine reads the same stale count and all 30 pass the check). With
// it, exactly 10 succeed, every time.
func TestEnroll_SeatLimit_NeverExceededUnderConcurrency(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	ctx := context.Background()

	const seatLimit = 10
	const contenders = 30
	limit := seatLimit
	courseID := enrollmenttest.SeedCourse(t, env, &limit)

	studentIDs := make([]uuid.UUID, contenders)
	for i := range studentIDs {
		studentIDs[i] = enrollmenttest.SeedStudent(t, env)
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	successes, fullRejections, otherErrors := 0, 0, 0

	for _, studentID := range studentIDs {
		wg.Add(1)
		go func(sid uuid.UUID) {
			defer wg.Done()
			_, err := flowtest.Enroll(ctx, svc, sid, courseID)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				successes++
			default:
				if appErr, ok := apperrors.As(err); ok && appErr.Code == "course_full" {
					fullRejections++
				} else {
					otherErrors++
					t.Logf("unexpected enrollment error: %v", err)
				}
			}
		}(studentID)
	}
	wg.Wait()

	if otherErrors != 0 {
		t.Fatalf("expected only success or course_full errors, got %d unexpected errors", otherErrors)
	}
	if successes != seatLimit {
		t.Fatalf("expected exactly %d successful enrollments, got %d (seat limit violated or under-filled)", seatLimit, successes)
	}
	if fullRejections != contenders-seatLimit {
		t.Fatalf("expected %d course_full rejections, got %d", contenders-seatLimit, fullRejections)
	}

	// The counter itself must match reality — not just the count of
	// successful calls, in case a bug double-counts or under-counts.
	var actualCount int
	if err := env.DB.Raw(`SELECT enrollment_count FROM courses WHERE id = ?`, courseID).Row().Scan(&actualCount); err != nil {
		t.Fatalf("read back enrollment_count: %v", err)
	}
	if actualCount != seatLimit {
		t.Fatalf("courses.enrollment_count = %d, want %d — counter drifted from actual successful enrollments", actualCount, seatLimit)
	}

	var actualRows int64
	if err := env.DB.Raw(`SELECT count(*) FROM enrollments WHERE course_id = ? AND status = 'active'`, courseID).Row().Scan(&actualRows); err != nil {
		t.Fatalf("count enrollment rows: %v", err)
	}
	if actualRows != seatLimit {
		t.Fatalf("actual enrollment rows = %d, want %d", actualRows, seatLimit)
	}
}

// TestEnroll_DuplicateAttempt_ExactlyOneSucceeds: the same student firing
// concurrent duplicate enrollment requests (e.g. a double-clicked button)
// must result in exactly one active enrollment, enforced by the partial
// unique index (RFC §5.3.4), not by application-level de-duplication that
// could itself race.
func TestEnroll_DuplicateAttempt_ExactlyOneSucceeds(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	ctx := context.Background()

	courseID := enrollmenttest.SeedCourse(t, env, nil) // unlimited seats — isolates duplicate-detection from seat-limit logic
	studentID := enrollmenttest.SeedStudent(t, env)

	const attempts = 10
	var wg sync.WaitGroup
	var mu sync.Mutex
	successes, conflicts, otherErrors := 0, 0, 0

	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := flowtest.Enroll(ctx, svc, studentID, courseID)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				successes++
			default:
				if appErr, ok := apperrors.As(err); ok && appErr.Code == "already_enrolled" {
					conflicts++
				} else {
					otherErrors++
					t.Logf("unexpected error: %v", err)
				}
			}
		}()
	}
	wg.Wait()

	if otherErrors != 0 {
		t.Fatalf("expected only success or already_enrolled errors, got %d unexpected errors", otherErrors)
	}
	if successes != 1 {
		t.Fatalf("expected exactly 1 successful enrollment out of %d concurrent attempts, got %d", attempts, successes)
	}
}

func TestWithdraw_ThenReenroll_Allowed(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	ctx := context.Background()

	courseID := enrollmenttest.SeedCourse(t, env, nil)
	studentID := enrollmenttest.SeedStudent(t, env)

	e, err := flowtest.Enroll(ctx, svc, studentID, courseID)
	if err != nil {
		t.Fatalf("initial enroll: %v", err)
	}
	if err := svc.Withdraw(ctx, studentID, e.ID); err != nil {
		t.Fatalf("withdraw: %v", err)
	}

	// A plain unique constraint would block this; the partial index
	// (WHERE status IN ('active','completed')) must permit it.
	if _, err := flowtest.Enroll(ctx, svc, studentID, courseID); err != nil {
		t.Fatalf("expected re-enrollment after withdrawal to succeed, got: %v", err)
	}
}

func TestEnroll_UnpublishedCourse_Rejected(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	ctx := context.Background()

	instructorID := uuid.Must(uuid.NewV7())
	courseID := uuid.Must(uuid.NewV7())
	env.DB.Exec(`INSERT INTO courses (id, instructor_id, slug) VALUES (?, ?, ?)`, courseID, instructorID, courseID.String())
	studentID := enrollmenttest.SeedStudent(t, env)

	_, err := flowtest.Enroll(ctx, svc, studentID, courseID)
	if err == nil {
		t.Fatal("expected enrollment in an unpublished course to be rejected")
	}
	appErr, ok := apperrors.As(err)
	if !ok || appErr.Code != "course_not_published" {
		t.Fatalf("expected course_not_published, got: %v", err)
	}
}

// TestGetByID_ReturnsOwnEnrollment_RejectsOthers is the IDOR check
// GetByID's own doc comment describes: loading the resource and comparing
// student_id against the caller, not just trusting the client only ever
// requests its own enrollment ID.
func TestGetByID_ReturnsOwnEnrollment_RejectsOthers(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	ctx := context.Background()

	courseID := enrollmenttest.SeedCourse(t, env, nil)
	owner := enrollmenttest.SeedStudent(t, env)
	other := enrollmenttest.SeedStudent(t, env)

	e, err := flowtest.Enroll(ctx, svc, owner, courseID)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}

	got, err := svc.GetByID(ctx, owner, e.ID)
	if err != nil {
		t.Fatalf("GetByID (owner): %v", err)
	}
	if got.ID != e.ID || got.StudentID != owner {
		t.Fatalf("unexpected enrollment returned to owner: %+v", got)
	}

	if _, err := svc.GetByID(ctx, other, e.ID); err == nil {
		t.Fatal("expected a non-owning student to be rejected")
	} else if appErr, ok := apperrors.As(err); !ok || appErr.Code != "not_your_enrollment" {
		t.Fatalf("expected not_your_enrollment, got: %v", err)
	}

	if _, err := svc.GetByID(ctx, owner, uuid.Must(uuid.NewV7())); err == nil {
		t.Fatal("expected a non-existent enrollment ID to be rejected")
	} else if appErr, ok := apperrors.As(err); !ok || appErr.Code != "not_found" {
		t.Fatalf("expected not_found for a non-existent enrollment, got: %v", err)
	}
}

// TestListMine_ReturnsOnlyCallersOwnEnrollments proves the query is scoped
// to the caller across more than one enrolled course and more than one
// student, not just that it returns something.
func TestListMine_ReturnsOnlyCallersOwnEnrollments(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	ctx := context.Background()

	courseA := enrollmenttest.SeedCourse(t, env, nil)
	courseB := enrollmenttest.SeedCourse(t, env, nil)
	mine := enrollmenttest.SeedStudent(t, env)
	someoneElse := enrollmenttest.SeedStudent(t, env)

	eA, err := flowtest.Enroll(ctx, svc, mine, courseA)
	if err != nil {
		t.Fatalf("Enroll courseA: %v", err)
	}
	eB, err := flowtest.Enroll(ctx, svc, mine, courseB)
	if err != nil {
		t.Fatalf("Enroll courseB: %v", err)
	}
	if _, err := flowtest.Enroll(ctx, svc, someoneElse, courseA); err != nil {
		t.Fatalf("Enroll someoneElse: %v", err)
	}

	list, err := svc.ListMine(ctx, mine)
	if err != nil {
		t.Fatalf("ListMine: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("expected exactly 2 enrollments for the caller, got %d: %+v", len(list), list)
	}
	ids := map[uuid.UUID]bool{list[0].ID: true, list[1].ID: true}
	if !ids[eA.ID] || !ids[eB.ID] {
		t.Fatalf("expected ListMine to return both of the caller's own enrollments, got %+v", list)
	}
	for _, e := range list {
		if e.StudentID != mine {
			t.Fatalf("expected every returned enrollment to belong to the caller, got one owned by %s", e.StudentID)
		}
	}
}
