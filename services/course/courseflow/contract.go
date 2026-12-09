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
)

// EnrollInput is what EnrollWorkflow needs: the student and the course.
type EnrollInput struct {
	StudentID uuid.UUID
	CourseID  uuid.UUID
}

// EnrollWorkflowID names one enrollment request, not the enrollment: the same
// request retried (a client that repeats its Idempotency-Key, a handler that
// crashed after starting the workflow) attaches to the run already in flight,
// while a later request, even for the same student and course, is a new run.
// That matters because the same student may enroll again after withdrawing; the
// business rule "at most one active enrollment" is the database's unique index,
// never the workflow id. requestKey is the Idempotency-Key, or a fresh uuid when
// the client sent none.
func EnrollWorkflowID(studentID, courseID uuid.UUID, requestKey string) string {
	return "enroll-" + studentID.String() + "-" + courseID.String() + "-" + shortHash(requestKey)
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8])
}
