// Package identitytest runs the identity workflows in process, for tests of
// anything that starts them (the service, the HTTP routes, the bootstrap
// command) without a Temporal server. The steps are the same service methods the
// activities call, in the same order the workflows run them.
package identitytest

import (
	"context"
	"encoding/json"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identity"
)

// NewInline returns a runner whose steps are svc's database steps. It records the
// events the flows produce instead of publishing them (Inline.Events). svc is
// used by the steps only; give the service under test the runner with
// WithRunner, usually the same service.
func NewInline(svc *identity.Service) *eventflowtest.Inline {
	in := eventflowtest.NewInline()
	in.On(identityflow.ActivateWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
		var inp identityflow.ActivateInput
		if err := json.Unmarshal(raw, &inp); err != nil {
			return eventflow.Outcome{}, err
		}
		ev, err := svc.DoActivateUser(ctx, f, inp.UserID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(map[string]string{"user_id": inp.UserID.String()}, ev)
	})
	in.On(identityflow.RoleChangeWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
		var inp identityflow.RoleChangeInput
		if err := json.Unmarshal(raw, &inp); err != nil {
			return eventflow.Outcome{}, err
		}
		return changeRole(ctx, svc, f, inp)
	})
	in.On(identityflow.ProfileWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
		var inp identityflow.ProfileInput
		if err := json.Unmarshal(raw, &inp); err != nil {
			return eventflow.Outcome{}, err
		}
		ev, err := svc.DoUpdateProfile(ctx, f, inp)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(nil, ev)
	})
	in.On(identityflow.BootstrapAdminWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
		var inp identityflow.BootstrapInput
		if err := json.Unmarshal(raw, &inp); err != nil {
			return eventflow.Outcome{}, err
		}
		// Two changes under one workflow id: each gets its own flow key, as the two
		// activities of the real workflow do.
		ev, err := svc.DoActivateUser(ctx, step.Flow{Key: f.Key + "/activate", WorkflowID: f.WorkflowID}, inp.UserID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		if ev != nil {
			in.Record(*ev)
		}
		return changeRole(ctx, svc, step.Flow{Key: f.Key + "/role", WorkflowID: f.WorkflowID},
			identityflow.RoleChangeInput{TargetUserID: inp.UserID, Role: "admin", Status: "active"})
	})
	return in
}

// changeRole is ChangeRoleWorkflow in process: the database step, then the Redis
// write.
func changeRole(ctx context.Context, svc *identity.Service, f step.Flow, inp identityflow.RoleChangeInput) (eventflow.Outcome, error) {
	v, ev, err := svc.DoChangeRole(ctx, f, inp)
	if err != nil {
		return eventflow.Outcome{}, err
	}
	if err := svc.SeedTokenVersion(ctx, inp.TargetUserID, v.TokenVersion); err != nil {
		return eventflow.Outcome{}, err
	}
	return eventflow.NewOutcome(v, ev)
}
