package publish

import (
	publishflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"go.temporal.io/sdk/workflow"
)

// Registry is the part of a Temporal worker Register needs (worker.Worker
// satisfies it).
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers PublishCourseWorkflow under WorkflowName,
// explicitly rather than by the Go function's name: the same string the starter
// (course.Service.Publish) passes to ExecuteWorkflow.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(PublishCourseWorkflow, workflow.RegisterOptions{Name: publishflow.WorkflowName})
	r.RegisterWorkflowWithOptions(ReleaseStalePublishWorkflow, workflow.RegisterOptions{Name: publishflow.ReleaseStaleWorkflowName})
}
