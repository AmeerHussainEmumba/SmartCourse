package domain

import (
	"net/http"
	"time"

	"github.com/google/uuid"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// Enrollment is a student in a course. At most one of CompletedAt and
// WithdrawnAt is set; neither means active.
type Enrollment struct {
	ID          uuid.UUID
	StudentID   uuid.UUID
	CourseID    uuid.UUID
	EnrolledAt  time.Time
	CompletedAt *time.Time
	WithdrawnAt *time.Time
}

// Enrollment states. Active, completed and withdrawn are a row's; the others
// are what the status reads answer while a workflow runs or after it refused
// (owner decision 2026-12-28: the calls that start a workflow answer 202).
const (
	EnrollmentActive    = "active"
	EnrollmentCompleted = "completed"
	EnrollmentWithdrawn = "withdrawn"
	// EnrollmentPending: the enroll workflow runs; no row yet.
	EnrollmentPending = "pending"
	// EnrollmentRejected: the enroll workflow refused (course_full,
	// prerequisite_not_met, already_enrolled, ...); no row, ever.
	EnrollmentRejected = "rejected"
	// EnrollmentFailed: the enroll workflow ended without deciding (terminated,
	// timed out); no row. Enrolling again with a new Idempotency-Key is safe.
	EnrollmentFailed = "failed"
	// EnrollmentWithdrawing: the row is active and a withdrawal (the student's,
	// or the instructor's removal) runs.
	EnrollmentWithdrawing = "withdrawing"
	// EnrollmentCompleting: the row is active and the completion its last
	// lesson started runs (the progress read only).
	EnrollmentCompleting = "completing"
)

// Request is how the latest asynchronous request on a resource stands when it
// has not changed the resource: still running (pending), refused (rejected,
// with the refusal's code and message) or ended any other way (failed). The
// status reads answer it next to the resource's own state.
type Request struct {
	Action  string // enroll, withdraw, remove, complete_course, unarchive, delete
	State   string // pending, rejected, failed
	Reason  string // the refusal's code; workflow_failed for failed
	Message string
}

// Request states.
const (
	RequestPending  = "pending"
	RequestRejected = "rejected"
	RequestFailed   = "failed"
)

// Status is the enrollment's state.
func (e Enrollment) Status() string {
	switch {
	case e.CompletedAt != nil:
		return EnrollmentCompleted
	case e.WithdrawnAt != nil:
		return EnrollmentWithdrawn
	}
	return EnrollmentActive
}

// Certificate is the permanent record of a completed course, with its own
// copies of the student's name and the course title.
type Certificate struct {
	ID               uuid.UUID
	VerificationCode string
	EnrollmentID     uuid.UUID
	StudentID        uuid.UUID
	CourseID         uuid.UUID
	StudentName      string
	CourseTitle      string
	IssuedAt         time.Time
}

// Enrollment refusals (the codes the API doc names).
var (
	ErrEnrollmentNotFound  = apperrors.New(http.StatusNotFound, "not_found", "Enrollment not found.")
	ErrCourseFull          = apperrors.New(http.StatusConflict, "course_full", "This course is full.")
	ErrEnrollmentClosed    = apperrors.New(http.StatusConflict, "enrollment_closed", "This course is not taking enrollments.")
	ErrCourseUnavailable   = apperrors.New(http.StatusConflict, "course_unavailable", "This course is not available.")
	ErrAlreadyEnrolled     = apperrors.New(http.StatusConflict, "already_enrolled", "You are already enrolled in this course or have completed it.")
	ErrPrerequisiteNotMet  = apperrors.New(http.StatusConflict, "prerequisite_not_met", "Complete this course's prerequisites first.")
	ErrEnrollmentInactive  = apperrors.New(http.StatusConflict, "enrollment_not_active", "This enrollment is not active.")
	ErrLessonNotInCourse   = apperrors.New(http.StatusNotFound, "not_found", "Lesson not found.")
	ErrCertificateNotFound = apperrors.New(http.StatusNotFound, "not_found", "Certificate not found.")
)
