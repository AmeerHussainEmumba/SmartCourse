package main

import (
	"context"
	"encoding/json"
	"errors"

	"go.temporal.io/api/serviceerror"
	temporalclient "go.temporal.io/sdk/client"
)

// workflowStarter starts a parked workflow again for a replay
// (replay.Starter), over the lazy Temporal client: audit-api boots and serves
// every other route while Temporal is down; only such a replay answers 503.
type workflowStarter struct {
	c temporalclient.Client
}

// StartWorkflow starts workflowType under id on taskQueue with the stored
// input. A workflow already running under id is a success: the client returns
// its run (the SDK's default), and an AlreadyStarted error is read the same way.
func (s workflowStarter) StartWorkflow(ctx context.Context, id, workflowType, taskQueue string, input json.RawMessage) error {
	_, err := s.c.ExecuteWorkflow(ctx, temporalclient.StartWorkflowOptions{ID: id, TaskQueue: taskQueue}, workflowType, input)
	var started *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &started) {
		return nil
	}
	return err
}
