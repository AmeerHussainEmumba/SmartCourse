package eventflow

import (
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"
)

// Registry is the part of a Temporal worker Register needs.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
	RegisterActivityWithOptions(a any, options activity.RegisterOptions)
}

// Register puts the publish workflow and activity on r under their contract
// names. Every worker that runs a flow ending in HandOff, HandOffAll or Publish calls it.
func Register(r Registry, a *Activities) {
	r.RegisterWorkflowWithOptions(PublishEventWorkflow, workflow.RegisterOptions{Name: PublishEventWorkflowName})
	r.RegisterActivityWithOptions(a.PublishEvent, activity.RegisterOptions{Name: ActivityPublishEvent})
}
