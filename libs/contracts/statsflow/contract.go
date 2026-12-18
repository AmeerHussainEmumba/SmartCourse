// Package statsflow is the contract of the twice-daily stats check (sequence
// doc, flow 21): a Temporal schedule starts StatsCheckWorkflow at 07:00 and
// 19:00 Asia/Karachi; it compares analytics' counts with the owners' (course
// for courses and enrollments, identity for users), rechecks what differs
// after 5 minutes, and repairs what differs at both checks row by row: the
// owner re-sends the rows that differ as full-state resync events (event_seq
// taken under its row lock) and analytics deletes rows the owner does not
// have. The 07:00 run also compares course's user_directory and
// notification's recipients with identity.
package statsflow

import (
	"time"

	"github.com/google/uuid"
)

// Names.
const (
	WorkflowName = "StatsCheckWorkflow"
	ScheduleID   = "stats-check"
	// ScheduleCron and ScheduleZone: 07:00 and 19:00 in Pakistan.
	ScheduleCron = "0 7,19 * * *"
	ScheduleZone = "Asia/Karachi"
	// RecheckAfter is the timer between the two checks.
	RecheckAfter = 5 * time.Minute
	// Page is how many courses, enrollments or users one step reads.
	Page = 1000
	// MaxRepairs bounds the courses one run repairs; more differing courses
	// are logged as an incident (a mass difference is a bug to look at, not
	// something to re-send blindly).
	MaxRepairs = 200
)

// Activity names and internal paths, by service.
const (
	ActivityAnalyticsCoursePage   = "StatsAnalyticsCoursePage"
	ActivityAnalyticsCourseCounts = "StatsAnalyticsCourseCounts"
	ActivityAnalyticsRows         = "StatsAnalyticsEnrollmentRows"
	ActivityAnalyticsDelete       = "StatsAnalyticsDeleteEnrollments"
	ActivityAnalyticsUsers        = "StatsAnalyticsUserCounts"
	ActivityCourseIDs             = "StatsCourseIDs"
	ActivityCourseCounts          = "StatsCourseCounts"
	ActivityCourseRepair          = "StatsCourseRepair"
	ActivityCourseDirectory       = "StatsCourseDirectoryCount"
	ActivityIdentityUsers         = "StatsIdentityUserCounts"
	ActivityIdentityResend        = "StatsIdentityResendUsers"
	ActivityRecipients            = "StatsNotificationRecipientCount"

	PathAnalyticsCoursePage   = "/internal/v1/stats/course-page"
	PathAnalyticsCourseCounts = "/internal/v1/stats/course-counts"
	PathAnalyticsRows         = "/internal/v1/stats/enrollment-rows"
	PathAnalyticsDelete       = "/internal/v1/stats/delete-enrollments"
	PathAnalyticsUsers        = "/internal/v1/stats/user-counts"
	PathCourseIDs             = "/internal/v1/stats/course-ids"
	PathCourseCounts          = "/internal/v1/stats/course-counts"
	PathCourseRepair          = "/internal/v1/stats/repair-course"
	PathCourseDirectory       = "/internal/v1/stats/directory-count"
	PathIdentityUsers         = "/internal/v1/stats/user-counts"
	PathIdentityResend        = "/internal/v1/stats/resend-users"
	PathRecipients            = "/internal/v1/stats/recipient-count"
)

// PageInput reads a page after After (by id).
type PageInput struct {
	After *uuid.UUID `json:"after,omitempty"`
	Limit int        `json:"limit"`
}

// IDsInput names courses.
type IDsInput struct {
	IDs []uuid.UUID `json:"ids"`
}

// CourseCount is one course's figures on one side. Status is live, archived
// or deleted (deleted on the owner's side: the course does not exist).
type CourseCount struct {
	CourseID  uuid.UUID `json:"course_id"`
	Status    string    `json:"status"`
	Active    int64     `json:"active"`
	Completed int64     `json:"completed"`
	Withdrawn int64     `json:"withdrawn"`
}

// Counts is a list of course figures and the next page's cursor.
type Counts struct {
	Courses []CourseCount `json:"courses"`
	Next    *uuid.UUID    `json:"next,omitempty"`
}

// IDs is a page of course ids.
type IDs struct {
	IDs  []uuid.UUID `json:"ids"`
	Next *uuid.UUID  `json:"next,omitempty"`
}

// Row is one enrollment as analytics has it.
type Row struct {
	EnrollmentID uuid.UUID `json:"enrollment_id"`
	Status       string    `json:"status"`
}

// RowsInput reads a course's enrollment rows after After.
type RowsInput struct {
	CourseID uuid.UUID  `json:"course_id"`
	After    *uuid.UUID `json:"after,omitempty"`
	Limit    int        `json:"limit"`
}

// Rows is a page of analytics' rows of a course.
type Rows struct {
	Rows []Row      `json:"rows"`
	Next *uuid.UUID `json:"next,omitempty"`
}

// RepairInput hands the owner analytics' rows of a page of a course (and the
// status analytics has for the course); the owner re-sends what differs.
type RepairInput struct {
	CourseID        uuid.UUID  `json:"course_id"`
	AnalyticsStatus string     `json:"analytics_status"`
	After           *uuid.UUID `json:"after,omitempty"`
	Rows            []Row      `json:"rows"`
	// Last says this is the last page of analytics' rows: the owner then also
	// re-sends its rows after the last id analytics has.
	Last bool `json:"last"`
}

// Repaired is a repair step's result (its events are in the outcome).
type Repaired struct {
	Resent  int         `json:"resent"`
	Missing []uuid.UUID `json:"missing"` // analytics rows the owner does not have
	// Through, when set, is the last owner row this step covered: the owner
	// had a full page (Page rows) before the end of the asked range, so the
	// next page starts after Through (analytics' rows are read again from
	// there) instead of after analytics' page. Missing covers ids up to it.
	Through *uuid.UUID `json:"through,omitempty"`
}

// DeleteInput deletes analytics' rows of a course the owner does not have.
type DeleteInput struct {
	CourseID uuid.UUID   `json:"course_id"`
	IDs      []uuid.UUID `json:"ids"`
}

// UserCounts counts users by "role/status" (identity: every user who is not
// pending).
type UserCounts struct {
	Counts map[string]int64 `json:"counts"`
	Total  int64            `json:"total"`
}

// Total is one copy's row count.
type Total struct {
	Total int64 `json:"total"`
}

// ResendInput re-sends a page of users after After.
type ResendInput struct {
	After *uuid.UUID `json:"after,omitempty"`
	Limit int        `json:"limit"`
}

// Resent is a page of re-sent users.
type Resent struct {
	Resent int        `json:"resent"`
	Next   *uuid.UUID `json:"next,omitempty"`
}

// Differs reports whether two sides of a course disagree.
func Differs(a, b CourseCount) bool {
	return a.Status != b.Status || a.Active != b.Active || a.Completed != b.Completed || a.Withdrawn != b.Withdrawn
}
