package publish

import (
	"go.temporal.io/sdk/workflow"

	publishflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
)

// Registry is what Register needs of a worker.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers the publish workflows by their contract names.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(PublishCourseWorkflow, workflow.RegisterOptions{Name: publishflow.WorkflowName})
	r.RegisterWorkflowWithOptions(ReleasePublishWorkflow, workflow.RegisterOptions{Name: publishflow.ReleaseWorkflowName})
}
