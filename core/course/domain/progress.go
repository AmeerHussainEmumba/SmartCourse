package domain

import (
	"time"

	"github.com/google/uuid"
)

// LessonProgress mirrors `lesson_progress` (migrations/course/000003_enrollment.up.sql).
// Rows are pre-created at enrollment time (core/course/enrollment) — this
// module only ever updates them, never inserts.
type LessonProgress struct {
	ID            uuid.UUID `gorm:"primaryKey"`
	EnrollmentID  uuid.UUID
	LessonKey     uuid.UUID
	CompletedAt   *time.Time
	LastPositionS int
	UpdatedAt     time.Time
}

func (LessonProgress) TableName() string { return "lesson_progress" }
