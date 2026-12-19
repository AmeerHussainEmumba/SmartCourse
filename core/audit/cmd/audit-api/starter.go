package main

import (
	"context"
	"encoding/json"
	"errors"

	"go.temporal.io/api/serviceerror"
	temporalclient "go.temporal.io/sdk/client"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/replay"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// executor is the part of the Temporal client a replay uses.
type executor interface {
	ExecuteWorkflow(ctx context.Context, options temporalclient.StartWorkflowOptions, workflow any, args ...any) (temporalclient.WorkflowRun, error)
}

// workflowStarter starts a parked workflow again for a replay
// (replay.Starter), over the lazy Temporal client: audit-api boots and serves
// every other route while Temporal is down; only such a replay answers 503.
type workflowStarter struct {
	c executor
}

// StartWorkflow starts workflowType under id on taskQueue with the stored
// input. It never joins an open run: the client is asked to fail when one is
// already open under id (the parked run may still be closing), and that is
// replay.ErrWorkflowRunning.
//
// The admin who asked for the replay (the verified token on ctx) is the
// workflow's actor (eventflow.WithActor; the client's ActorPropagator carries
// it to every activity), so the events the replayed run writes are audited as
// that admin's, not as "system".
func (s workflowStarter) StartWorkflow(ctx context.Context, id, workflowType, taskQueue string, input json.RawMessage) error {
	if who, ok := auth.FromContext(ctx); ok {
		ctx = eventflow.WithActor(ctx, who.UserID)
	}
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
