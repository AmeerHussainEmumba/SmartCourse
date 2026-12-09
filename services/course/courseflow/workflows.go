package courseflow

import (
	"encoding/json"

	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Registry is the part of a Temporal worker Register needs.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers every workflow of this package under its contract name.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(EnrollWorkflow, workflow.RegisterOptions{Name: EnrollWorkflowName})
}

// EnrollWorkflow enrolls a student: the Enroll activity takes the seat in one
// transaction (the course row lock, the seat and prerequisite checks, the
// enrollment, its progress rows and the counter) and returns the enrollment and
// student_enrolled; the event is then handed to a detached publish. A rejection
// ("course full", "already enrolled", "not published") ends the workflow without
// retry, before anything is committed.
func EnrollWorkflow(ctx workflow.Context, in EnrollInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, ActivityEnroll, in)
}
