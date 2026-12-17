package course

import (
	"encoding/json"

	"go.temporal.io/sdk/workflow"

	courseflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Registry is the part of a Temporal worker Register needs.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers every workflow of this package under its contract name.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(EnrollWorkflow, workflow.RegisterOptions{Name: courseflow.EnrollWorkflowName})
	r.RegisterWorkflowWithOptions(WithdrawWorkflow, workflow.RegisterOptions{Name: courseflow.WithdrawWorkflowName})
	r.RegisterWorkflowWithOptions(CompleteLessonWorkflow, workflow.RegisterOptions{Name: courseflow.CompleteLessonWorkflowName})
	r.RegisterWorkflowWithOptions(ArchiveCourseWorkflow, workflow.RegisterOptions{Name: courseflow.ArchiveCourseWorkflowName})
	r.RegisterWorkflowWithOptions(IssueCertificateWorkflow, workflow.RegisterOptions{Name: courseflow.IssueCertificateWorkflowName})
}

// EnrollWorkflow enrolls a student: the Enroll activity takes the seat in one
// transaction (the course row lock, the seat and prerequisite checks, the
// enrollment, its progress rows and the counter) and returns the enrollment and
// student_enrolled; the event is then handed to a detached publish. A rejection
// ("course full", "already enrolled", "not published") ends the workflow without
// retry, before anything is committed.
func EnrollWorkflow(ctx workflow.Context, in courseflow.EnrollInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, courseflow.ActivityEnroll, in)
}

// WithdrawWorkflow withdraws an enrollment: one transaction frees the seat and
// returns student_withdrawn, which is handed to a detached publish. An enrollment
// that is already withdrawn or completed is a no-op with no event.
func WithdrawWorkflow(ctx workflow.Context, in courseflow.WithdrawInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, courseflow.ActivityWithdraw, in)
}

// CompleteLessonWorkflow marks a lesson complete: one transaction returns
// lesson_completed and, when it was the last lesson, course_completed too; both
// are handed to detached publishes.
func CompleteLessonWorkflow(ctx workflow.Context, in courseflow.CompleteLessonInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, courseflow.ActivityCompleteLesson, in)
}

// ArchiveCourseWorkflow archives a course (after the step has checked that the
// instructor owns it) and publishes course_archived, which the enrollment
// archival consumer reacts to.
func ArchiveCourseWorkflow(ctx workflow.Context, in courseflow.ArchiveInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, courseflow.ActivityArchiveCourse, in)
}

// IssueCertificateWorkflow issues the certificate of a completed enrollment and
// publishes certificate_issued. Nobody waits on it (the course_completed
// consumer starts it and moves on), so the event is published inside the
// workflow.
func IssueCertificateWorkflow(ctx workflow.Context, in courseflow.IssueCertificateInput) (json.RawMessage, error) {
	return eventflow.ChangeAsync(ctx, courseflow.ActivityIssueCertificate, in)
}
