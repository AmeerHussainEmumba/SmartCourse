//go:build integration

// What this file checks, against real Postgres (RFC §18.2): that a
// course.course_archived event actually withdraws the course's active students,
// through the registered consumer handler (enrollment.Handlers) — not a direct
// call to an unexported function, which would only prove the function does what
// it does, not that it's wired up.
package enrollment_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	enrollmentconsumer "github.com/AmeerHussainEmumba/SmartCourse/core/course/consumers/enrollment"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// TestHandleCourseArchived_WithdrawsActiveEnrollments is the regression
// test for the supervisor-flagged gap: "if a course is archived, all
// active students of it should be outrolled." One student is withdrawn
// BEFORE the archive, specifically to prove the handler only touches
// still-active enrollments and leaves an already-withdrawn one's
// withdrawn_at alone, not just that it withdraws everyone indiscriminately.
func TestHandleCourseArchived_WithdrawsActiveEnrollments(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	ctx := context.Background()

	courseID := seedCourse(t, env, nil)
	studentA, studentB, studentC := seedStudent(t, env), seedStudent(t, env), seedStudent(t, env)

	for _, sid := range []uuid.UUID{studentA, studentB, studentC} {
		if _, err := flowtest.Enroll(ctx, svc, sid, courseID); err != nil {
			t.Fatalf("Enroll %s: %v", sid, err)
		}
	}
	if err := svc.Withdraw(ctx, studentA, mustEnrollmentID(t, env, studentA, courseID)); err != nil {
		t.Fatalf("Withdraw studentA ahead of archive: %v", err)
	}

	var preArchiveWithdrawnAt time.Time
	if err := env.DB.Raw(`SELECT withdrawn_at FROM enrollments WHERE student_id = ? AND course_id = ?`, studentA, courseID).
		Row().Scan(&preArchiveWithdrawnAt); err != nil {
		t.Fatalf("read studentA's pre-archive withdrawn_at: %v", err)
	}

	var countBefore int
	env.DB.Raw(`SELECT enrollment_count FROM courses WHERE id = ?`, courseID).Row().Scan(&countBefore)
	if countBefore != 2 {
		t.Fatalf("expected enrollment_count 2 after one withdrawal of three enrollments, got %d", countBefore)
	}

	// The real trigger: course.ArchiveCourse sets archived_at and produces this
	// event, which reaches the consumer from Kafka. Delivered directly here (not
	// through core/course/course) because this test file, like
	// service_integration_test.go, doesn't import core/course/course —
	// RFC §4.4's module boundary applies to test code too.
	archived := eventing.DecodedEvent{
		EventID: uuid.New(), AggregateType: "course", AggregateID: courseID, EventType: "course.course_archived",
		SchemaVersion: 1, Payload: []byte(`{"course_id":"` + courseID.String() + `"}`),
	}
	if err := env.DB.Transaction(func(tx *gorm.DB) error {
		return enrollmentconsumer.Handlers()[0].Handle(ctx, tx, archived)
	}); err != nil {
		t.Fatalf("archival handler: %v", err)
	}

	var statuses []string
	env.DB.Raw(`SELECT status FROM enrollments WHERE course_id = ? ORDER BY student_id`, courseID).
		Scan(&statuses) //nolint:errcheck // assertion below catches a wrong result either way
	for _, s := range statuses {
		if s != "withdrawn" {
			t.Fatalf("expected every enrollment withdrawn after archive, got statuses %v", statuses)
		}
	}

	var countAfter int
	env.DB.Raw(`SELECT enrollment_count FROM courses WHERE id = ?`, courseID).Row().Scan(&countAfter)
	if countAfter != 0 {
		t.Fatalf("expected enrollment_count 0 after archiving withdrew the remaining active students, got %d", countAfter)
	}

	var postArchiveWithdrawnAt time.Time
	if err := env.DB.Raw(`SELECT withdrawn_at FROM enrollments WHERE student_id = ? AND course_id = ?`, studentA, courseID).
		Row().Scan(&postArchiveWithdrawnAt); err != nil {
		t.Fatalf("read studentA's post-archive withdrawn_at: %v", err)
	}
	if !postArchiveWithdrawnAt.Equal(preArchiveWithdrawnAt) {
		t.Fatalf("expected the archive handler to leave an already-withdrawn enrollment's withdrawn_at untouched; was %v, now %v",
			preArchiveWithdrawnAt, postArchiveWithdrawnAt)
	}
}

func mustEnrollmentID(t *testing.T, env *testenv.Env, studentID, courseID uuid.UUID) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := env.DB.Raw(`SELECT id FROM enrollments WHERE student_id = ? AND course_id = ?`, studentID, courseID).Row().Scan(&id); err != nil {
		t.Fatalf("look up enrollment id: %v", err)
	}
	return id
}
