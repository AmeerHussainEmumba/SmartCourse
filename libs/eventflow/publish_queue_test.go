package eventflow_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// The publish activity runs on a queue of its own when one is set (ADR-0039): a
// Kafka outage keeps its attempts in that queue's worker pool, so it cannot take
// the slots of the steps that call the services. Unset, it runs on the queue of the
// workflow that calls it, as every flow did before.
func publishedOnQueue(t *testing.T) string {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	var queue string
	env.RegisterActivityWithOptions(func(ctx context.Context, _ eventflow.EventInput) error {
		queue = activity.GetInfo(ctx).TaskQueue
		return nil
	}, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.ExecuteWorkflow(eventflow.PublishEventWorkflow, eventflow.EventInput{EventType: "x.y"})
	require.NoError(t, env.GetWorkflowError())
	return queue
}

func TestSetPublishActivityQueue_MovesThePublishActivity(t *testing.T) {
	t.Cleanup(func() { eventflow.SetPublishActivityQueue("") })
	eventflow.SetPublishActivityQueue("publish-events")
	require.Equal(t, "publish-events", publishedOnQueue(t))
}

func TestPublishActivity_StaysOnTheWorkflowsQueueByDefault(t *testing.T) {
	eventflow.SetPublishActivityQueue("")
	require.Equal(t, "default-test-taskqueue", publishedOnQueue(t), "the test environment's own queue")
}
