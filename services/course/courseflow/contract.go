// Package courseflow holds the course service's request-driven workflows other
// than publishing: enrollment, withdrawal, lesson progress, archiving and
// certificates (ADR-0037). Each is the same shape: a database activity (a course
// service method, one transaction, returns the event it produced) followed by a
// detached publish of that event (libs/eventflow).
//
// Like publishflow, the workflows call their activities BY NAME and import no
// database or service code (imports_test.go enforces it). Names and the JSON
// shape of the inputs are wire format: Temporal stores them in workflow history,
// so never rename one without a versioning plan. A flow's queue is
// publishflow.TaskQueue: course-worker serves every course workflow from it.
package courseflow

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/google/uuid"
)

// Workflow and activity names, registered explicitly rather than by Go name.
const (
	EnrollWorkflowName = "EnrollWorkflow"
	ActivityEnroll     = "Enroll"

	WithdrawWorkflowName = "WithdrawWorkflow"
	ActivityWithdraw     = "Withdraw"

	CompleteLessonWorkflowName = "CompleteLessonWorkflow"
	ActivityCompleteLesson     = "CompleteLesson"

	ArchiveCourseWorkflowName = "ArchiveCourseWorkflow"
	ActivityArchiveCourse     = "ArchiveCourse"

	IssueCertificateWorkflowName = "IssueCertificateWorkflow"
	ActivityIssueCertificate     = "IssueCertificate"
)

// EnrollInput is what EnrollWorkflow needs: the student, the course and the id the
// enrollment gets. The API generates the id so its 202 can name the enrollment
// before the workflow has created it (ADR-0038). A run started before this field
// existed carries the zero id, and the database step picks one.
type EnrollInput struct {
	EnrollmentID uuid.UUID
	StudentID    uuid.UUID
	CourseID     uuid.UUID
}

// The memo keys of an enroll run. The status read of the API takes the owner and
// the course from the memo while the enrollment row does not exist yet.
const (
	MemoStudentID = "student_id"
	MemoCourseID  = "course_id"
)

// EnrollWorkflowID names the run that creates one enrollment: the id the API
// generated for the request. A retried request (the same Idempotency-Key) never
// reaches the workflow, because the API replays its stored 202; a later request,
// even for the same student and course, is a new enrollment id and so a new run
// (the same student may enroll again after withdrawing: the one-active-enrollment
// rule is the database's unique index, never the workflow id).
func EnrollWorkflowID(enrollmentID uuid.UUID) string {
	return "enroll-" + enrollmentID.String()
}

// WithdrawInput is what WithdrawWorkflow needs: who asks and which enrollment.
type WithdrawInput struct {
	StudentID    uuid.UUID
	EnrollmentID uuid.UUID
}

// WithdrawWorkflowID names one withdraw request (a fresh requestKey per call:
// withdrawing is idempotent in the database, so a repeat is harmless).
func WithdrawWorkflowID(enrollmentID uuid.UUID, requestKey string) string {
	return "withdraw-" + enrollmentID.String() + "-" + shortHash(requestKey)
}

// CompleteLessonInput is what CompleteLessonWorkflow needs.
type CompleteLessonInput struct {
	StudentID    uuid.UUID
	EnrollmentID uuid.UUID
	LessonKey    uuid.UUID
}

// CompleteLessonWorkflowID names one completion request; completing a lesson is
// idempotent in the database (a repeat changes no row and has no event).
func CompleteLessonWorkflowID(enrollmentID, lessonKey uuid.UUID, requestKey string) string {
	return "complete-lesson-" + enrollmentID.String() + "-" + lessonKey.String() + "-" + shortHash(requestKey)
}

// ArchiveInput is what ArchiveCourseWorkflow needs: the course and the
// instructor asking (the step checks ownership).
type ArchiveInput struct {
	CourseID     uuid.UUID
	InstructorID uuid.UUID
}

// ArchiveWorkflowID names one archive request.
func ArchiveWorkflowID(courseID uuid.UUID, requestKey string) string {
	return "archive-" + courseID.String() + "-" + shortHash(requestKey)
}

// IssueCertificateInput is what IssueCertificateWorkflow needs: the completed
// enrollment and its student, as progress.course_completed carried them.
type IssueCertificateInput struct {
	EnrollmentID uuid.UUID
	StudentID    uuid.UUID
}

// IssueCertificateWorkflowID is derived from the id of the course_completed event
// that triggers it, so a redelivered event starts nothing new: the certificate
// issuer's Kafka consumer starts it, and starting an id already running attaches
// to it.
func IssueCertificateWorkflowID(completedEventID uuid.UUID) string {
	return "certificate-" + completedEventID.String()
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8])
}
