package v1

import (
	"time"

	"github.com/google/uuid"
)

// EnrollRequest is POST /enrollments (with an Idempotency-Key header).
type EnrollRequest struct {
	CourseID uuid.UUID `json:"course_id" binding:"required"`
}

// EnrollmentResponse is one enrollment, and GET /enrollments/{id}, the status
// read of enroll and withdraw. Status is active, completed or withdrawn for a
// row; pending (the enroll runs, no row yet), rejected or failed (the enroll
// refused or ended without deciding: Reason and Message say why, and there is
// no row and no enrolled_at), or withdrawing (a withdrawal runs).
type EnrollmentResponse struct {
	ID          uuid.UUID  `json:"id"`
	CourseID    uuid.UUID  `json:"course_id"`
	CourseSlug  string     `json:"course_slug,omitempty"`
	CourseTitle string     `json:"course_title,omitempty"`
	Status      string     `json:"status"`
	Reason      string     `json:"reason,omitempty"`
	Message     string     `json:"message,omitempty"`
	EnrolledAt  *time.Time `json:"enrolled_at,omitempty"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
	WithdrawnAt *time.Time `json:"withdrawn_at,omitempty"`
	// LastRequest is a withdrawal that was refused or failed (the enrollment
	// is still active).
	LastRequest *RequestStatus `json:"last_request,omitempty"`
	// Progress, in the list.
	LessonsCompleted *int64 `json:"lessons_completed,omitempty"`
	LessonsTotal     *int64 `json:"lessons_total,omitempty"`
}

// RequestStatus is the latest asynchronous request on a resource that has not
// changed it: pending (still running), rejected (refused; Reason is the
// error code, Message the text) or failed (ended any other way; Reason
// workflow_failed; the resource beside it shows whether the change was made,
// since a workflow can fail after its step committed). Action names the request: enroll, withdraw, remove,
// complete_course, unarchive, delete.
type RequestStatus struct {
	Action  string `json:"action"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

// AcceptedResponse is the 202 of a call that started a workflow on an
// enrollment: POST /enrollments (status pending, with course_id), POST
// /enrollments/{id}/withdraw (withdrawing). The Location header names the
// status read, GET /enrollments/{id}.
type AcceptedResponse struct {
	ID       uuid.UUID  `json:"id"`
	CourseID *uuid.UUID `json:"course_id,omitempty"`
	Status   string     `json:"status"`
}

// RemoveAcceptedResponse is the 202 of DELETE /courses/{id}/students/{studentId}
// (status withdrawing). Location: GET /courses/{id}/students/{studentId}.
type RemoveAcceptedResponse struct {
	EnrollmentID uuid.UUID `json:"enrollment_id"`
	CourseID     uuid.UUID `json:"course_id"`
	StudentID    uuid.UUID `json:"student_id"`
	Status       string    `json:"status"`
}

// StudentStatusResponse is GET /courses/{id}/students/{studentId}, the
// instructor's status read of a removal: the student's newest enrollment in
// the course. Status is active, completed, withdrawn, or withdrawing while a
// removal runs; LastRequest is a removal that was refused or failed.
type StudentStatusResponse struct {
	EnrollmentID uuid.UUID      `json:"enrollment_id"`
	CourseID     uuid.UUID      `json:"course_id"`
	StudentID    uuid.UUID      `json:"student_id"`
	Status       string         `json:"status"`
	EnrolledAt   time.Time      `json:"enrolled_at"`
	CompletedAt  *time.Time     `json:"completed_at,omitempty"`
	WithdrawnAt  *time.Time     `json:"withdrawn_at,omitempty"`
	LastRequest  *RequestStatus `json:"last_request,omitempty"`
}

// EnrollmentPageResponse is GET /enrollments.
type EnrollmentPageResponse struct {
	Items      []EnrollmentResponse `json:"items"`
	NextCursor string               `json:"next_cursor,omitempty"`
}

// ProgressResponse is GET /enrollments/{id}/progress, the status read of lesson
// completion. Status is the enrollment's (active, completed, withdrawn), or
// completing while the completion the last lesson started runs.
// CourseCompleted is true once the enrollment is completed (the certificate is
// then in GET /certificates). LastRequest is a completion that was refused
// (name_pending, not_authorized, ...) or failed.
type ProgressResponse struct {
	Status              string         `json:"status"`
	CourseCompleted     bool           `json:"course_completed"`
	CompletedLessonKeys []uuid.UUID    `json:"completed_lesson_keys"`
	LessonsCompleted    int            `json:"lessons_completed"`
	LessonsTotal        int64          `json:"lessons_total"`
	Percent             int            `json:"percent"`
	LastRequest         *RequestStatus `json:"last_request,omitempty"`
}

// LessonAcceptedResponse is the 202 of POST
// /enrollments/{id}/lessons/{lessonKey}/complete. Status is recorded (the
// lesson is saved, the course not finished), completing (it was the last
// lesson: the completion runs) or completed (the course was already completed
// with it). Location: GET /enrollments/{id}/progress.
type LessonAcceptedResponse struct {
	EnrollmentID uuid.UUID `json:"enrollment_id"`
	LessonKey    uuid.UUID `json:"lesson_key"`
	Status       string    `json:"status"`
}

// CertificateResponse is one certificate.
type CertificateResponse struct {
	ID               uuid.UUID `json:"id"`
	VerificationCode string    `json:"verification_code"`
	CourseID         uuid.UUID `json:"course_id,omitempty"`
	StudentName      string    `json:"student_name,omitempty"`
	CourseTitle      string    `json:"course_title,omitempty"`
	IssuedAt         time.Time `json:"issued_at,omitempty"`
}

// CertificatePageResponse is GET /certificates.
type CertificatePageResponse struct {
	Items      []CertificateResponse `json:"items"`
	NextCursor string                `json:"next_cursor,omitempty"`
}

// VerifyResponse is GET /certificates/verify/{code}.
type VerifyResponse struct {
	Valid       bool      `json:"valid"`
	StudentName string    `json:"student_name"`
	CourseTitle string    `json:"course_title"`
	IssuedAt    time.Time `json:"issued_at"`
}

// EnrollmentSwitchRequest is PUT /courses/{id}/enrollment.
type EnrollmentSwitchRequest struct {
	Open *bool `json:"open" binding:"required"`
}
