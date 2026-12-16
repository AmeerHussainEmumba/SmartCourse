//go:build integration

// DELETE /enrollments/{id} answers 202 (ADR-0038): what the service checks from
// its own schema before it starts the workflow, and what it starts.
package enrollment_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/enrollmenttest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// An active enrollment starts one WithdrawWorkflow and the API changes nothing.
func TestWithdraw_StartsTheWorkflowAndChangesNothing(t *testing.T) {
	env, svc, f := fakeFixture(t)
	course, student := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedStudent(t, env)
	id := insertEnrollment(t, env, student, course, "active")

	if err := svc.Withdraw(context.Background(), student, id); err != nil {
		t.Fatal(err)
	}

	if len(f.accepts) != 1 || f.accepts[0].name != courseflow.WithdrawWorkflowName {
		t.Fatalf("started %+v, want one %s", f.accepts, courseflow.WithdrawWorkflowName)
	}
	in, ok := f.accepts[0].in.(courseflow.WithdrawInput)
	if !ok || in.StudentID != student || in.EnrollmentID != id {
		t.Errorf("input = %+v, want the student and the enrollment", f.accepts[0].in)
	}
	var status string
	env.DB.Raw(`SELECT status::text FROM enrollments WHERE id = ?`, id).Row().Scan(&status)
	if status != "active" {
		t.Errorf("status %q after Withdraw, want active until the workflow runs", status)
	}
}

// What the API can see on its own is refused at once and starts nothing.
func TestWithdraw_CheapRefusals_StartNothing(t *testing.T) {
	env, svc, f := fakeFixture(t)
	course, student := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedStudent(t, env)
	id := insertEnrollment(t, env, student, course, "active")

	if err := svc.Withdraw(context.Background(), student, uuid.New()); errCodeOf(err) != apperrors.ErrNotFound.Code {
		t.Errorf("unknown enrollment: %v, want 404", err)
	}
	if err := svc.Withdraw(context.Background(), enrollmenttest.SeedStudent(t, env), id); errCodeOf(err) != "not_your_enrollment" {
		t.Errorf("another student's enrollment: %v, want not_your_enrollment", err)
	}
	if len(f.accepts) != 0 {
		t.Errorf("%d workflows started for refused requests, want 0", len(f.accepts))
	}
}

// Withdrawing what is already withdrawn or completed is accepted and starts
// nothing: the database step was always idempotent.
func TestWithdraw_NothingToWithdraw_IsAcceptedAndStartsNothing(t *testing.T) {
	env, svc, f := fakeFixture(t)
	student := enrollmenttest.SeedStudent(t, env)
	for _, status := range []string{"withdrawn", "completed"} {
		id := insertEnrollment(t, env, student, enrollmenttest.SeedCourse(t, env, nil), status)
		if err := svc.Withdraw(context.Background(), student, id); err != nil {
			t.Errorf("%s: %v, want it accepted", status, err)
		}
	}
	if len(f.accepts) != 0 {
		t.Errorf("%d workflows started, want 0", len(f.accepts))
	}
}

// Temporal unreachable: the error comes back.
func TestWithdraw_StartFailureIsReturned(t *testing.T) {
	env, svc, f := fakeFixture(t)
	f.acceptErr = apperrors.ErrUnavailable
	course, student := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedStudent(t, env)
	id := insertEnrollment(t, env, student, course, "active")
	if err := svc.Withdraw(context.Background(), student, id); err == nil {
		t.Fatal("want the start error")
	}
}
