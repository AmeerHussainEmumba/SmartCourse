package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"go.temporal.io/api/serviceerror"
	temporalclient "go.temporal.io/sdk/client"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/replay"
)

// fakeClient implements only ExecuteWorkflow of the Temporal client.
type fakeClient struct {
	temporalclient.Client
	err  error
	opts temporalclient.StartWorkflowOptions
	typ  any
	args []any
}

func (f *fakeClient) ExecuteWorkflow(_ context.Context, o temporalclient.StartWorkflowOptions, wf any, args ...any) (temporalclient.WorkflowRun, error) {
	f.opts, f.typ, f.args = o, wf, args
	return nil, f.err
}

// A replay starts the stored workflow under its id and queue with the stored
// input, never joining an open run; an open run is replay.ErrWorkflowRunning,
// any other failure is returned as it is.
func TestWorkflowStarter_StartsWithTheStoredInputAndNeverJoinsAnOpenRun(t *testing.T) {
	in := json.RawMessage(`{"Seq":5}`)
	c := &fakeClient{}
	if err := (workflowStarter{c: c}).StartWorkflow(context.Background(), "wf-1", "CourseStepsWorkflow", "identity-flows", in); err != nil {
		t.Fatal(err)
	}
	if c.opts.ID != "wf-1" || c.opts.TaskQueue != "identity-flows" || !c.opts.WorkflowExecutionErrorWhenAlreadyStarted {
		t.Fatalf("options = %+v", c.opts)
	}
	if c.typ != "CourseStepsWorkflow" || len(c.args) != 1 || string(c.args[0].(json.RawMessage)) != string(in) {
		t.Fatalf("type %v args %v", c.typ, c.args)
	}

	c.err = serviceerror.NewWorkflowExecutionAlreadyStarted("open", "req", "run")
	if err := (workflowStarter{c: c}).StartWorkflow(context.Background(), "wf-1", "T", "q", in); !errors.Is(err, replay.ErrWorkflowRunning) {
		t.Fatalf("open run: err = %v", err)
	}
	boom := errors.New("temporal unavailable")
	c.err = boom
	if err := (workflowStarter{c: c}).StartWorkflow(context.Background(), "wf-1", "T", "q", in); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
}
