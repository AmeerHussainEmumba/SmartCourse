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
	"crypto/sha256"
	"encoding/hex"
	"strings"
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
	// MaxUserRepairs bounds the users of the 07:00 copy compare that a run
	// keeps and re-sends one by one; when more differ, the run re-sends every
	// user instead (a mass difference: a copy's consumer was down).
	MaxUserRepairs = 5000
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
	ActivityCourseDirectory       = "StatsCourseDirectoryDigests"
	ActivityIdentityUsers         = "StatsIdentityUserCounts"
	ActivityIdentityDigests       = "StatsIdentityUserDigests"
	ActivityIdentityResend        = "StatsIdentityResendUsers"
	ActivityRecipients            = "StatsNotificationRecipientDigests"

	PathAnalyticsCoursePage   = "/internal/v1/stats/course-page"
	PathAnalyticsCourseCounts = "/internal/v1/stats/course-counts"
	PathAnalyticsRows         = "/internal/v1/stats/enrollment-rows"
	PathAnalyticsDelete       = "/internal/v1/stats/delete-enrollments"
	PathAnalyticsUsers        = "/internal/v1/stats/user-counts"
	PathCourseIDs             = "/internal/v1/stats/course-ids"
	PathCourseCounts          = "/internal/v1/stats/course-counts"
	PathCourseRepair          = "/internal/v1/stats/repair-course"
	PathCourseDirectory       = "/internal/v1/stats/directory-digests"
	PathIdentityUsers         = "/internal/v1/stats/user-counts"
	PathIdentityDigests       = "/internal/v1/stats/user-digests"
	PathIdentityResend        = "/internal/v1/stats/resend-users"
	PathRecipients            = "/internal/v1/stats/recipient-digests"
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

// ResendInput re-sends a page of users after After, or, when IDs is set, only
// those users (at most Page).
type ResendInput struct {
	After *uuid.UUID  `json:"after,omitempty"`
	Limit int         `json:"limit"`
	IDs   []uuid.UUID `json:"ids,omitempty"`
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

// DigestInput reads the rows of a user copy (or identity's users) to compare,
// by id: the IDs when set (at most Page), otherwise the rows after After up to
// and including Upto (to the end when nil), at most Limit of them. Salt is the
// run's; it goes into every digest.
type DigestInput struct {
	Salt  string      `json:"salt"`
	After *uuid.UUID  `json:"after,omitempty"`
	Upto  *uuid.UUID  `json:"upto,omitempty"`
	IDs   []uuid.UUID `json:"ids,omitempty"`
	Limit int         `json:"limit"`
}

// Digest is one copy row's digest.
type Digest struct {
	UserID uuid.UUID `json:"user_id"`
	Hash   string    `json:"hash"`
}

// Digests is a page of a copy's digests and, when the page stopped at Limit,
// the next cursor.
type Digests struct {
	Rows []Digest   `json:"rows"`
	Next *uuid.UUID `json:"next,omitempty"`
}

// UserDigest is what identity says each copy should hold of a user. Directory
// is empty for a deleted user: course's user_directory keeps the name it had,
// so only the row's presence is compared.
type UserDigest struct {
	UserID    uuid.UUID `json:"user_id"`
	Directory string    `json:"directory,omitempty"`
	Recipient string    `json:"recipient"`
}

// UserDigests is a page of identity's users who are not pending, and the
// next cursor when the page is full.
type UserDigests struct {
	Users []UserDigest `json:"users"`
	Next  *uuid.UUID   `json:"next,omitempty"`
}

// DirectoryDigest is a user_directory row's digest: the user's name.
func DirectoryDigest(salt string, id uuid.UUID, fullName string) string {
	return digest(salt, id.String(), fullName)
}

// RecipientDigest is a recipients row's digest: email, name and status (a
// deleted user's email and name are empty in the copy, and in identity's
// digest too).
func RecipientDigest(salt string, id uuid.UUID, email, fullName, status string) string {
	return digest(salt, id.String(), email, fullName, status)
}

// digest is the first 8 bytes of SHA-256 over the salted fields: enough to
// tell a row from another (a collision is 1 in 2^64 per row), and no email or
// name goes into the workflow's history.
func digest(salt string, fields ...string) string {
	h := sha256.Sum256([]byte(salt + "\x00" + strings.Join(fields, "\x00")))
	return hex.EncodeToString(h[:8])
}
