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

// Enrollment states.
const (
	EnrollmentActive    = "active"
	EnrollmentCompleted = "completed"
	EnrollmentWithdrawn = "withdrawn"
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
