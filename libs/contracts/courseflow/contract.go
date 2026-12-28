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
	"fmt"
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

// enrollmentIDNamespace is the UUIDv5 namespace of EnrollmentID.
var enrollmentIDNamespace = uuid.MustParse("2b0f7f4e-3c1d-4f7a-9a55-6d8e1c0b4a21")

// EnrollmentID is the id course-api gives the enrollment of one POST
// /enrollments: UUIDv5 of the student, the course and the client's
// Idempotency-Key (length-prefixed parts). It is deterministic, so a repeat with
// the same key answers the same 202 and id, and the status read can name the
// workflow from the id alone (EnrollWorkflowID) without storing anything.
func EnrollmentID(studentID, courseID uuid.UUID, key string) uuid.UUID {
	var b []byte
	for _, p := range []string{studentID.String(), courseID.String(), key} {
		b = fmt.Appendf(b, "%d:%s|", len(p), p)
	}
	return uuid.NewSHA1(enrollmentIDNamespace, b)
}

// EnrollWorkflowID names an enroll by the enrollment id it would create
// (EnrollmentID: the student, the course and the Idempotency-Key), so a retry
// with the same key joins the run, another key starts a new one, and GET
// /enrollments/{id} can describe the run when no row exists yet (pending) or
// ever (rejected).
func EnrollWorkflowID(enrollmentID uuid.UUID) string {
	return "enroll-" + enrollmentID.String()
}

// EnrollMemoStudent and EnrollMemoCourse are the memo keys of an enroll run: the
// status read answers only the student who asked (anyone else gets 404) and
// names the course while no row exists. Ids only, never personal data.
const (
	EnrollMemoStudent = "student_id"
	EnrollMemoCourse  = "course_id"
)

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

// WithdrawWorkflowID names the student's own withdrawal of an enrollment, and
// RemoveWorkflowID the course instructor's removal of it. One id per
// enrollment and kind, so the status read finds the run from the enrollment id
// alone, a repeat while it runs joins it, and a refused attempt (a suspended
// student) never answers the instructor's removal. course-api starts them with
// eventflow.RetryFailedRuns, so a new attempt after a refusal runs again; a
// completed run has withdrawn the enrollment, and the API refuses a second
// attempt before starting. The step's row lock makes the two kinds racing
// harmless: the second is refused as enrollment_not_active.
func WithdrawWorkflowID(enrollmentID uuid.UUID) string {
	return "withdraw-" + enrollmentID.String()
}

// RemoveWorkflowID: see WithdrawWorkflowID.
func RemoveWorkflowID(enrollmentID uuid.UUID) string {
	return "remove-" + enrollmentID.String()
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

// CompleteWorkflowID names the completion that the lesson lessonKey of the
// enrollment starts (it is the last lesson left). The progress read finds it
// from the enrollment and its one remaining lesson, without storing anything. A
// double click joins the run. course-api starts it with
// eventflow.RetryFailedRuns, so a click after a refusal ("not authorized", the
// name not known yet) runs it again; a run that completed is never repeated (it
// completed the course, or recorded the lesson when a publish had added another).
func CompleteWorkflowID(enrollmentID, lessonKey uuid.UUID) string {
	return "complete-" + enrollmentID.String() + "-" + lessonKey.String()
}

// CompleteAgainWorkflowID names the completion a click on a lesson already
// recorded starts when nothing is left: the course's lessons changed since the
// lesson was recorded (a run of CompleteWorkflowID that answered not finished
// because a publish had added a lesson, which a later publish removed), so the
// lesson's own id may have completed and would not run again. The live version
// names the set of lessons, so a double click joins and a later publish gets a
// new id.
func CompleteAgainWorkflowID(enrollmentID, lessonKey, liveVersionID uuid.UUID) string {
	return CompleteWorkflowID(enrollmentID, lessonKey) + "-" + liveVersionID.String()
}

// CodeNamePending is the code of the completion step's refusal when the
// student's name has not reached course's user_directory yet: nothing is
// written, and the certificate (a permanent copy carrying the name) waits.
// CompleteCourseWorkflow retries such a refusal CompleteNameAttempts times in
// all, CompleteNameRetryFirst apart and doubling, then ends with it, so the run
// always closes; the student's next click is a new request.
const CodeNamePending = "name_pending"

// Bounded retries of a completion whose name is pending: 5 attempts, waits of
// 1, 2, 4 and 8 s (15 s together; the request does not wait, the progress
// read shows the run as completing meanwhile).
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
