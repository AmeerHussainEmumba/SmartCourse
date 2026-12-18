package main

import (
	"context"
	"encoding/json"
	"errors"

	"go.temporal.io/api/serviceerror"
	temporalclient "go.temporal.io/sdk/client"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/replay"
)

// workflowStarter starts a parked workflow again for a replay
// (replay.Starter), over the lazy Temporal client: audit-api boots and serves
// every other route while Temporal is down; only such a replay answers 503.
type workflowStarter struct {
	c temporalclient.Client
}

// StartWorkflow starts workflowType under id on taskQueue with the stored
// input. It never joins an open run: the client is asked to fail when one is
// already open under id (the parked run may still be closing), and that is
// replay.ErrWorkflowRunning.
func (s workflowStarter) StartWorkflow(ctx context.Context, id, workflowType, taskQueue string, input json.RawMessage) error {
	_, err := s.c.ExecuteWorkflow(ctx, startOptions(id, taskQueue), workflowType, input)
	var started *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &started) {
		return replay.ErrWorkflowRunning
	}
	return err
}

func startOptions(id, taskQueue string) temporalclient.StartWorkflowOptions {
	return temporalclient.StartWorkflowOptions{ID: id, TaskQueue: taskQueue, WorkflowExecutionErrorWhenAlreadyStarted: true}
}
