package v1

import (
	"time"

	"github.com/google/uuid"
)

// EnrollRequest is POST /enrollments (with an Idempotency-Key header).
type EnrollRequest struct {
	CourseID uuid.UUID `json:"course_id" binding:"required"`
}

// EnrollmentResponse is one enrollment.
type EnrollmentResponse struct {
	ID          uuid.UUID  `json:"id"`
	CourseID    uuid.UUID  `json:"course_id"`
	CourseSlug  string     `json:"course_slug,omitempty"`
	CourseTitle string     `json:"course_title,omitempty"`
	Status      string     `json:"status"`
	EnrolledAt  time.Time  `json:"enrolled_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
	WithdrawnAt *time.Time `json:"withdrawn_at,omitempty"`
	// Progress, in the list.
	LessonsCompleted *int64 `json:"lessons_completed,omitempty"`
	LessonsTotal     *int64 `json:"lessons_total,omitempty"`
}

// PendingResponse is the 202 of an enroll still being decided.
type PendingResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
}

// EnrollmentPageResponse is GET /enrollments.
type EnrollmentPageResponse struct {
	Items      []EnrollmentResponse `json:"items"`
	NextCursor string               `json:"next_cursor,omitempty"`
}

// ProgressResponse is GET /enrollments/{id}/progress.
type ProgressResponse struct {
	CompletedLessonKeys []uuid.UUID `json:"completed_lesson_keys"`
	LessonsCompleted    int         `json:"lessons_completed"`
	LessonsTotal        int64       `json:"lessons_total"`
	Percent             int         `json:"percent"`
}

// CompleteLessonResponse is POST /enrollments/{id}/lessons/{lessonKey}/complete.
type CompleteLessonResponse struct {
	CourseCompleted bool                 `json:"course_completed"`
	Certificate     *CertificateResponse `json:"certificate,omitempty"`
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
