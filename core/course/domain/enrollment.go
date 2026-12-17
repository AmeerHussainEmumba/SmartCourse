package domain

import (
	"time"

	"github.com/google/uuid"
)

type EnrollmentStatus string

const (
	StatusActive    EnrollmentStatus = "active"
	StatusCompleted EnrollmentStatus = "completed"
	StatusWithdrawn EnrollmentStatus = "withdrawn"
)

// What Status reports for an enrollment that has no row: the run is still going
// (pending), ended by refusing the request (rejected, with the refusal's code and
// message) or ended any other way (failed). Rows only ever hold the three above.
const (
	StatusPending  EnrollmentStatus = "pending"
	StatusRejected EnrollmentStatus = "rejected"
	StatusFailed   EnrollmentStatus = "failed"
)

// Enrollment mirrors `enrollments` (migrations/course/000003_enrollment.up.sql).
type Enrollment struct {
	ID          uuid.UUID `gorm:"primaryKey"`
	StudentID   uuid.UUID
	CourseID    uuid.UUID
	Status      EnrollmentStatus
	EnrolledAt  time.Time
	CompletedAt *time.Time
	WithdrawnAt *time.Time
}

func (Enrollment) TableName() string { return "enrollments" }
