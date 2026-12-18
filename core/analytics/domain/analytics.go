// Package domain holds analytics' business types: the figures the dashboards
// show and the issues report.
package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

// Platform is GET /analytics/platform.
type Platform struct {
	TotalStudents        int64   `json:"total_students"`
	TotalInstructors     int64   `json:"total_instructors"`
	PublishedCourses     int64   `json:"total_courses_published"`
	AvgCoursesPerStudent float64 `json:"avg_courses_per_student"`
}

// PopularCourse is one item of GET /analytics/popular-courses.
type PopularCourse struct {
	CourseID    uuid.UUID `json:"course_id"`
	Enrollments int64     `json:"enrollments"`
}

// CourseStats is GET /analytics/courses/{id}.
type CourseStats struct {
	CourseID             uuid.UUID `json:"course_id"`
	Enrollments          int64     `json:"enrollments"`
	Active               int64     `json:"active"`
	Completed            int64     `json:"completed"`
	Withdrawn            int64     `json:"withdrawn"`
	CompletionRate       float64   `json:"completion_rate"`
	AvgSecondsToComplete *float64  `json:"avg_seconds_to_complete"`
}

// DailyCount is one day of GET /analytics/courses/{id}/daily-enrollments.
type DailyCount struct {
	Day         string `json:"day"`
	Enrollments int64  `json:"enrollments"`
}

// WorkflowFailure is one failed workflow, with its step and reason.
type WorkflowFailure struct {
	EventID    uuid.UUID  `json:"event_id"`
	Workflow   string     `json:"workflow"`
	CourseID   *uuid.UUID `json:"course_id,omitempty"`
	FailedStep string     `json:"failed_step"`
	Reason     string     `json:"reason"`
	FailedAt   time.Time  `json:"failed_at"`
}

// FailedEventsSummary is the dead-letter side of the issues report (MongoDB).
type FailedEventsSummary struct {
	Total                      int64            `json:"total"`
	Unresolved                 int64            `json:"unresolved"`
	Replayed                   int64            `json:"replayed"`
	ByEventType                map[string]int64 `json:"by_event_type"`
	ByConsumer                 map[string]int64 `json:"by_consumer"`
	OldestUnresolvedAgeSeconds *int64           `json:"oldest_unresolved_age_seconds"`
}

// ErrSourceUnavailable is a failed-events source that cannot answer.
var ErrSourceUnavailable = errors.New("analytics: failed-events source unavailable")
