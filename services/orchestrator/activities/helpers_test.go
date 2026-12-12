package activities_test

import (
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/services/orchestrator/activities"
)

func workflowOptions(name string) workflow.RegisterOptions {
	return workflow.RegisterOptions{Name: name}
}

// identityActs is what the identity workflow test registers: the activities of
// activities.Identity as methods, so the tests read like the registration.
type identityActs = *activities.Identity

func newIdentityActs(c *internalapi.Client) identityActs { return activities.NewIdentity(c) }
