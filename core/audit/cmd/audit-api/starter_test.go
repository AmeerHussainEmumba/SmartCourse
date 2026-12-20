package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/replay"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// A replay hands the stored input to the workflow as json.RawMessage: the
// default converter must send those bytes as the JSON argument itself (not as
// a byte string), so the worker decodes it into the workflow's input type.
func TestStoredInputTravelsAsTheJSONArgument(t *testing.T) {
	in := json.RawMessage(`{"UserID":"u","Kind":"demoted","Seq":5}`)
	p, err := converter.GetDefaultDataConverter().ToPayload(in)
	if err != nil {
		t.Fatal(err)
	}
	if string(p.Metadata[converter.MetadataEncoding]) != converter.MetadataEncodingJSON || string(p.Data) != string(in) {
		t.Fatalf("payload = %s %q, want json %s", p.Metadata[converter.MetadataEncoding], p.Data, in)
	}
	var out struct {
		Kind string
		Seq  int64
	}
	if err := converter.GetDefaultDataConverter().FromPayload(p, &out); err != nil || out.Kind != "demoted" || out.Seq != 5 {
		t.Fatalf("decoded %+v, %v", out, err)
	}
}

// A replay never joins an open run (it may be the parked run still closing).
func TestStartOptions_FailWhenARunIsOpen(t *testing.T) {
	o := startOptions("role-change-courses-u", "identity-flows")
	if !o.WorkflowExecutionErrorWhenAlreadyStarted || o.ID != "role-change-courses-u" || o.TaskQueue != "identity-flows" {
		t.Fatalf("options = %+v", o)
	}
}

// fakeExecutor stands in for the Temporal client at its ExecuteWorkflow call.
type fakeExecutor struct {
	err   error
	ctx   context.Context
	opts  temporalclient.StartWorkflowOptions
	typ   any
	calls int
}

func (f *fakeExecutor) ExecuteWorkflow(ctx context.Context, o temporalclient.StartWorkflowOptions, wf any, _ ...any) (temporalclient.WorkflowRun, error) {
	f.calls++
	f.ctx, f.opts, f.typ = ctx, o, wf
	return nil, f.err
}

// The Temporal boundary: the SDK's WorkflowExecutionAlreadyStarted (also when
// wrapped) is replay.ErrWorkflowRunning; any other error passes through; a
// start is a nil error.
func TestWorkflowStarter_MapsAlreadyStarted(t *testing.T) {
	already := serviceerror.NewWorkflowExecutionAlreadyStarted("open", "req", "run")
	for name, tc := range map[string]struct {
		err  error
		want error
	}{
		"started":         {nil, nil},
		"already started": {already, replay.ErrWorkflowRunning},
		"wrapped":         {fmt.Errorf("start: %w", already), replay.ErrWorkflowRunning},
		"other":           {errors.New("unreachable"), nil},
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeExecutor{err: tc.err}
			err := workflowStarter{c: f}.StartWorkflow(context.Background(), "id", "T", "q", json.RawMessage(`{}`))
			switch {
			case tc.want != nil && !errors.Is(err, tc.want):
				t.Fatalf("err = %v, want %v", err, tc.want)
			case tc.want == nil && tc.err == nil && err != nil:
				t.Fatalf("err = %v, want nil", err)
			case tc.want == nil && tc.err != nil && (err != tc.err || errors.Is(err, replay.ErrWorkflowRunning)):
				t.Fatalf("err = %v, want %v passed through", err, tc.err)
			}
			if f.calls != 1 || f.opts.ID != "id" || f.opts.TaskQueue != "q" || !f.opts.WorkflowExecutionErrorWhenAlreadyStarted || f.typ != "T" {
				t.Fatalf("call = %d %+v %v", f.calls, f.opts, f.typ)
			}
		})
	}
}

// The replaying admin is the started workflow's actor, so the events of the
// replayed run are audited as the admin's. Mutation check: drop the
// eventflow.WithActor call and this fails.
func TestWorkflowStarter_TheReplayingAdminIsTheActor(t *testing.T) {
	admin := uuid.New()
	f := &fakeExecutor{}
	ctx := auth.WithIdentity(context.Background(), auth.Identity{UserID: admin, Role: "admin"})
	if err := (workflowStarter{c: f}).StartWorkflow(ctx, "id", "T", "q", json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	if got, ok := eventflow.ActorFrom(f.ctx); !ok || got != admin {
		t.Fatalf("actor = %v %v, want %v", got, ok, admin)
	}
}
