package eventflow

import (
	"context"
	"errors"
	"fmt"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/converter"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// FlowState is where a flow started with Start stands.
type FlowState int

const (
	// FlowNotFound: no workflow runs or ran under that id (or its history has
	// been removed after the namespace's retention).
	FlowNotFound FlowState = iota
	// FlowRunning: started and not finished (queued, or a step is retrying).
	FlowRunning
	// FlowCompleted: the workflow finished and its change is committed.
	FlowCompleted
	// FlowRejected: the request was refused (a 4xx such as "course full"); the
	// refusal is in FlowStatus.Rejection.
	FlowRejected
	// FlowFailed: it ended any other way (failed, cancelled, terminated, timed out).
	FlowFailed
)

// FlowStatus is what Lookup reports.
type FlowStatus struct {
	State FlowState
	// Memo holds the string values stored with the run by Start (WithMemo).
	Memo map[string]string
	// Rejection is the refusal the flow ended with, for FlowRejected.
	Rejection *apperrors.AppError
}

// Lookup reports how the flow started under workflowID stands. It never starts or
// changes anything. An error means Temporal could not be asked.
func (r TemporalRunner) Lookup(ctx context.Context, workflowID string) (FlowStatus, error) {
	resp, err := r.Client.DescribeWorkflowExecution(ctx, workflowID, "")
	if err != nil {
		var nf *serviceerror.NotFound
		if errors.As(err, &nf) {
			return FlowStatus{State: FlowNotFound}, nil
		}
		return FlowStatus{}, fmt.Errorf("describe %s: %w", workflowID, err)
	}
	info := resp.GetWorkflowExecutionInfo()
	memo, err := r.memo(info.GetMemo().GetFields())
	if err != nil {
		return FlowStatus{}, fmt.Errorf("describe %s: %w", workflowID, err)
	}
	out := FlowStatus{Memo: memo}
	switch info.GetStatus() {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
		out.State = FlowRunning
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		out.State = FlowCompleted
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED:
		// A finished run: its error is available at once.
		werr := r.Client.GetWorkflow(ctx, workflowID, "").Get(ctx, nil)
		if IsRejection(werr) {
			var app *apperrors.AppError
			if errors.As(Decode(werr), &app) {
				out.State, out.Rejection = FlowRejected, app
				return out, nil
			}
		}
		out.State = FlowFailed
	default:
		out.State = FlowFailed
	}
	return out, nil
}

// memo decodes the memo values with the runner's converter. A value that cannot
// be decoded is an error, never a silently empty memo: with the payload codec on
// (libs/temporal), a runner without the codec's converter cannot read what the
// client wrote, and an empty memo would read as "someone else's run" (a 404).
func (r TemporalRunner) memo(fields map[string]*commonpb.Payload) (map[string]string, error) {
	conv := r.Converter
	if conv == nil {
		conv = converter.GetDefaultDataConverter()
	}
	out := make(map[string]string, len(fields))
	for k, p := range fields {
		var s string
		if err := conv.FromPayload(p, &s); err != nil {
			return nil, fmt.Errorf("decode memo %q (is TemporalRunner.Converter the client's converter?): %w", k, err)
		}
		out[k] = s
	}
	return out, nil
}
