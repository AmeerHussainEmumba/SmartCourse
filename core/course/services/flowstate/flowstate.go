// Package flowstate turns how a workflow stands (eventflow.Lookup) into what
// course-api's status reads answer: the latest request on a resource that has
// not changed it yet (pending), or that ended without changing it (rejected
// with the refusal's code) or without finishing (failed).
package flowstate

import (
	"context"
	"log/slog"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// CodeWorkflowFailed is the reason of a request whose workflow ended any other
// way (failed, terminated, timed out). It does not say whether the change was
// made: a workflow can fail after its step committed. The read shows the
// resource as it is now beside the request.
const CodeWorkflowFailed = "workflow_failed"

const msgFailed = "The request did not finish; the current state is shown."

// Request is action's request as st describes it, or nil when the run is not
// there or has completed (the resource itself then shows the change).
func Request(action string, st eventflow.FlowStatus) *domain.Request {
	switch st.State {
	case eventflow.FlowRunning:
		return &domain.Request{Action: action, State: domain.RequestPending}
	case eventflow.FlowRejected:
		r := &domain.Request{Action: action, State: domain.RequestRejected}
		if st.Rejection != nil {
			r.Reason, r.Message = st.Rejection.Code, st.Rejection.Message
		}
		return r
	case eventflow.FlowFailed:
		return &domain.Request{Action: action, State: domain.RequestFailed, Reason: CodeWorkflowFailed, Message: msgFailed}
	}
	return nil
}

// Of looks up workflowID and returns action's request (nil, completed) for a
// read of a resource that exists. Temporal not answering is logged and read as
// no request: the resource's own state is still true, and a read must not fail
// because the workflow service is down. completed reports a run that has
// completed, so the caller can read the resource again (the change may have
// committed after its first read).
func Of(ctx context.Context, looker eventflow.Looker, action, workflowID string) (req *domain.Request, completed bool) {
	if looker == nil {
		return nil, false
	}
	st, err := looker.Lookup(ctx, workflowID)
	if err != nil {
		slog.WarnContext(ctx, "status read: the workflow could not be looked up; answering the row alone",
			slog.String("workflow_id", workflowID), slog.Any("error", err))
		return nil, false
	}
	return Request(action, st), st.State == eventflow.FlowCompleted
}
