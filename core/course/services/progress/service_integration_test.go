//go:build integration

// What this file checks, against real Postgres (RFC §18.2): marking a
// lesson complete is idempotent; an enrollment transitions to `completed`
// only once every lesson in the current published version is done, not
// before; and ownership is enforced. Run with `make test-integration`; see
// docs/guides/testing.md.
package progress_test

import (
	"context"
	"testing"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/progresstest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/google/uuid"
)

func TestMarkComplete_TransitionsEnrollmentOnlyWhenAllLessonsDone(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := progresstest.NewSvc(env)
	ctx := context.Background()

	enrollmentID, lessonKeys, studentID := progresstest.SeedEnrollmentWithTwoLessons(t, env)

	if err := svc.MarkComplete(ctx, studentID, enrollmentID, lessonKeys[0]); err != nil {
		t.Fatalf("mark first lesson complete: %v", err)
	}

	var status string
	env.DB.Raw(`SELECT status FROM enrollments WHERE id = ?`, enrollmentID).Row().Scan(&status)
	if status != "active" {
		t.Fatalf("expected enrollment still active after 1 of 2 lessons, got %s", status)
	}

	if err := svc.MarkComplete(ctx, studentID, enrollmentID, lessonKeys[1]); err != nil {
		t.Fatalf("mark second lesson complete: %v", err)
	}

	env.DB.Raw(`SELECT status FROM enrollments WHERE id = ?`, enrollmentID).Row().Scan(&status)
	if status != "completed" {
		t.Fatalf("expected enrollment completed after both lessons done, got %s", status)
	}

	var completedAtIsNull bool
	env.DB.Raw(`SELECT completed_at IS NULL FROM enrollments WHERE id = ?`, enrollmentID).Row().Scan(&completedAtIsNull)
	if completedAtIsNull {
		t.Fatal("expected completed_at to be set once the enrollment transitions to completed")
	}
}

func TestMarkComplete_IsIdempotent(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := progresstest.NewSvc(env)
	ctx := context.Background()

	enrollmentID, lessonKeys, studentID := progresstest.SeedEnrollmentWithTwoLessons(t, env)

	if err := svc.MarkComplete(ctx, studentID, enrollmentID, lessonKeys[0]); err != nil {
		t.Fatalf("first call: %v", err)
	}
	var firstCompletedAt string
	env.DB.Raw(`SELECT completed_at FROM lesson_progress WHERE enrollment_id = ? AND lesson_key = ?`, enrollmentID, lessonKeys[0]).
		Row().Scan(&firstCompletedAt)

	// Calling it again on an already-completed lesson must be a no-op
	// (RFC §8.3) — same completed_at, no error.
	if err := svc.MarkComplete(ctx, studentID, enrollmentID, lessonKeys[0]); err != nil {
		t.Fatalf("second (idempotent) call: %v", err)
	}
	var secondCompletedAt string
	env.DB.Raw(`SELECT completed_at FROM lesson_progress WHERE enrollment_id = ? AND lesson_key = ?`, enrollmentID, lessonKeys[0]).
		Row().Scan(&secondCompletedAt)

	if firstCompletedAt != secondCompletedAt {
		t.Fatalf("expected completed_at to be unchanged by a repeat call, got %s then %s", firstCompletedAt, secondCompletedAt)
	}
}

// TestGetProgress_ReflectsRealStateAndRejectsNonOwner is the regression
// test for a method with zero prior coverage: it must reflect actual
// marked-complete state (not just return an empty/default shape), and
// must enforce ownership the same way MarkComplete does.
func TestGetProgress_ReflectsRealStateAndRejectsNonOwner(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := progresstest.NewSvc(env)
	ctx := context.Background()

	enrollmentID, lessonKeys, studentID := progresstest.SeedEnrollmentWithTwoLessons(t, env)

	before, err := svc.GetProgress(ctx, studentID, enrollmentID)
	if err != nil {
		t.Fatalf("GetProgress before any completion: %v", err)
	}
	if len(before) != 2 {
		t.Fatalf("expected 2 progress items (one per lesson), got %d: %+v", len(before), before)
	}
	for _, item := range before {
		if item.CompletedAt != nil {
			t.Fatalf("expected no lesson completed yet, got %+v", item)
		}
	}

	if err := svc.MarkComplete(ctx, studentID, enrollmentID, lessonKeys[0]); err != nil {
		t.Fatalf("MarkComplete: %v", err)
	}

	after, err := svc.GetProgress(ctx, studentID, enrollmentID)
	if err != nil {
		t.Fatalf("GetProgress after completing one lesson: %v", err)
	}
	var sawCompleted, sawIncomplete bool
	for _, item := range after {
		switch item.LessonKey {
		case lessonKeys[0].String():
			if item.CompletedAt == nil {
				t.Fatalf("expected lesson %s to show completed_at after MarkComplete, got %+v", lessonKeys[0], item)
			}
			sawCompleted = true
		case lessonKeys[1].String():
			if item.CompletedAt != nil {
				t.Fatalf("expected lesson %s to remain incomplete, got %+v", lessonKeys[1], item)
			}
			sawIncomplete = true
		}
	}
	if !sawCompleted || !sawIncomplete {
		t.Fatalf("expected to see both the completed and the still-incomplete lesson, got %+v", after)
	}

	someoneElse := uuid.Must(uuid.NewV7())
	_, err = svc.GetProgress(ctx, someoneElse, enrollmentID)
	if err == nil {
		t.Fatal("expected reading someone else's enrollment progress to be rejected")
	}
	appErr, ok := apperrors.As(err)
	if !ok || appErr.Code != "not_your_enrollment" {
		t.Fatalf("expected not_your_enrollment, got: %v", err)
	}
}

func TestMarkComplete_RejectsNonOwner(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := progresstest.NewSvc(env)
	ctx := context.Background()

	enrollmentID, lessonKeys, _ := progresstest.SeedEnrollmentWithTwoLessons(t, env)
	someoneElse := uuid.Must(uuid.NewV7())

	err := svc.MarkComplete(ctx, someoneElse, enrollmentID, lessonKeys[0])
	if err == nil {
		t.Fatal("expected marking progress on someone else's enrollment to be rejected")
	}
	appErr, ok := apperrors.As(err)
	if !ok || appErr.Code != "not_your_enrollment" {
		t.Fatalf("expected not_your_enrollment, got: %v", err)
	}
}
