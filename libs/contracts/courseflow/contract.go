// Package courseflow is what the course flows' two sides share: course-api
// starts them and serves their steps on its internal API, the orchestrator
// runs them (ADR-0039). Enroll, withdraw (or an instructor's removal) and the
// completion of a course are one step each; the recheck after a publish that
// removed lessons pages through active enrollments in batches.
//
// Names and JSON shapes here are wire format: Temporal stores them in workflow
// history, so changing one breaks workflows already running.
package courseflow

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/google/uuid"
)

// Workflow and activity names.
const (
	EnrollWorkflowName         = "EnrollWorkflow"
	WithdrawWorkflowName       = "WithdrawWorkflow"
	CompleteCourseWorkflowName = "CompleteCourseWorkflow"
	RecheckWorkflowName        = "RecheckCompletionsWorkflow"

	ActivityEnroll         = "Enroll"
	ActivityWithdraw       = "Withdraw"
	ActivityCompleteCourse = "CompleteCourse"
	ActivityRecheck        = "RecheckCompletions"
)

// Internal API paths of the steps.
const (
	PathEnroll         = "/internal/v1/enrollments/enroll"
	PathWithdraw       = "/internal/v1/enrollments/withdraw"
	PathCompleteCourse = "/internal/v1/enrollments/complete"
	PathRecheck        = "/internal/v1/enrollments/recheck"
)

// RecheckBatch is how many active enrollments one Recheck step handles (the
// design's 500, todo N12): up to two events each, about 1 MB at most when every
// student of a batch completes, under Temporal's 2 MB payload limit.
const RecheckBatch = 500

// EnrollInput is the enroll workflow's and step's input. The enrollment id is
// made by course-api; a retry with the same Idempotency-Key joins the first
// run, whose id stands.
type EnrollInput struct {
	EnrollmentID uuid.UUID `json:"enrollment_id" binding:"required"`
	StudentID    uuid.UUID `json:"student_id" binding:"required"`
	CourseID     uuid.UUID `json:"course_id" binding:"required"`
}

// Enrolled is the enroll step's result.
type Enrolled struct {
	EnrollmentID uuid.UUID `json:"enrollment_id"`
	CourseID     uuid.UUID `json:"course_id"`
	EnrolledAt   time.Time `json:"enrolled_at"`
}

// EnrollWorkflowID names an enroll: the student, the course and the client's
// Idempotency-Key (hashed), so a retry joins the run and another key starts a
// new one.
func EnrollWorkflowID(studentID, courseID uuid.UUID, key string) string {
	return "enroll-" + studentID.String() + "-" + courseID.String() + "-" + shortHash(key)
}

// Withdraw reasons.
const (
	ReasonSelf    = "self"
	ReasonRemoved = "removed"
)

// WithdrawInput ends an active enrollment. The caller's right to do it (the
// student, or the course's instructor) is checked by course-api before the
// start.
type WithdrawInput struct {
	EnrollmentID uuid.UUID `json:"enrollment_id" binding:"required"`
	Reason       string    `json:"reason" binding:"required,oneof=self removed"`
}

// WithdrawWorkflowID names a withdrawal request: the enrollment and the
// request, so a refused attempt (a suspended student) never answers a later
// removal by the instructor. The step's row lock makes a second run harmless.
func WithdrawWorkflowID(enrollmentID, requestID uuid.UUID) string {
	return "withdraw-" + enrollmentID.String() + "-" + requestID.String()
}

// CompleteInput completes the lesson that finishes the course.
type CompleteInput struct {
	EnrollmentID uuid.UUID `json:"enrollment_id" binding:"required"`
	LessonKey    uuid.UUID `json:"lesson_key" binding:"required"`
}

// Completed is the complete step's result. Completed is false when a publish
// added a lesson in between: the lesson is recorded, the course is not done.
type Completed struct {
	Completed        bool       `json:"completed"`
	CertificateID    *uuid.UUID `json:"certificate_id,omitempty"`
	VerificationCode string     `json:"verification_code,omitempty"`
}

// CompleteWorkflowID names one completion request: the enrollment, the lesson
// and the request. A finished id replays its answer (eventflow.TemporalRunner),
// so a lesson-only id would answer every later click with the first run's
// refusal ("not authorized" while suspended, the name not known yet) or its
// completed:false. A double click starts two runs; the step serialises them on
// the enrollment row and answers the second with the first one's certificate,
// so nothing is done twice.
func CompleteWorkflowID(enrollmentID, lessonKey, requestID uuid.UUID) string {
	return "complete-" + enrollmentID.String() + "-" + lessonKey.String() + "-" + requestID.String()
}

// CodeNamePending is the code of the completion step's refusal when the
// student's name has not reached course's user_directory yet: nothing is
// written, and the certificate (a permanent copy carrying the name) waits.
// CompleteCourseWorkflow retries such a refusal CompleteNameAttempts times in
// all, CompleteNameRetryFirst apart and doubling, then ends with it, so the run
// always closes; the student's next click is a new request.
const CodeNamePending = "name_pending"

// Bounded retries of a completion whose name is pending: 5 attempts, waits of
// 1, 2, 4 and 8 s (15 s together, inside the request's 20 s wait).
const (
	CompleteNameAttempts   = 5
	CompleteNameRetryFirst = time.Second
)

// RecheckInput is one batch of the recheck: the active enrollments of the
// course after After (by id). Pass and Waiting are the workflow's own state,
// carried across continue-as-new and not sent to the step: Pass counts the
// passes over the whole course already finished (0 on the first), Waiting the
// students the current pass has skipped so far for a missing name.
type RecheckInput struct {
	CourseID uuid.UUID  `json:"course_id" binding:"required"`
	After    *uuid.UUID `json:"after,omitempty"`
	Pass     int        `json:"pass,omitempty"`
	Waiting  int        `json:"waiting,omitempty"`
}

// Rechecked is a batch's result: Next is the cursor of the next batch, nil
// after the last. Waiting counts the students of the batch who have done every
// live lesson but were skipped, unchanged, because their name is not in
// user_directory yet; the workflow runs another pass for them.
type Rechecked struct {
	Next      *uuid.UUID `json:"next,omitempty"`
	Completed int        `json:"completed"`
	Waiting   int        `json:"waiting,omitempty"`
}

// Retry passes of the recheck: the first waits RecheckRetryFirst, each next
// one twice as long, up to RecheckRetryMax.
const (
	RecheckRetryFirst = 30 * time.Second
	RecheckRetryMax   = time.Hour
)

// RecheckRetryDelay is how long pass number pass (1 for the first retry) waits
// before it starts.
func RecheckRetryDelay(pass int) time.Duration {
	d := RecheckRetryFirst
	for i := 1; i < pass && d < RecheckRetryMax; i++ {
		d *= 2
	}
	return min(d, RecheckRetryMax)
}

// RecheckMaxPasses is how many passes the recheck runs at most (the first
// included). Passes 1 to 7 wait 30 s to 32 min (about an hour together), every
// later one an hour, so 48 passes span about 41 hours: always one 07:00 stats
// check, whose user_directory repair restores a name that never arrived by
// event. A student still waiting after that is a fault, and the recheck stops
// with an error instead of scanning for ever.
const RecheckMaxPasses = 48

// RecheckRunTimeout bounds one run of the recheck (one pass, or part of one
// when Temporal suggests continue-as-new). Every pass is a new run with a new
// run id, so its steps' flow_results keys are new; the bound keeps a run well
// inside the 7-day flow_results prune.
const RecheckRunTimeout = 24 * time.Hour

// RecheckWorkflowID names the recheck after the publish run publishWorkflowID.
func RecheckWorkflowID(publishWorkflowID string) string { return "recheck-" + publishWorkflowID }

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8])
}
