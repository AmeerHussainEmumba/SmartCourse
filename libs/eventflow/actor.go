package eventflow

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/actor"

	"github.com/google/uuid"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"
)

// actorHeader is the Temporal header that carries the authenticated user from
// the request that started a flow to the activities of that flow.
const actorHeader = "smartcourse-actor-id"

// actorKey holds the actor in a workflow context (workflow.Context values are
// separate from context.Context ones).
type actorKey struct{}

// WithActor returns ctx carrying id as the user behind the work (package
// actor holds the key, so code without Temporal can read it).
func WithActor(ctx context.Context, id uuid.UUID) context.Context {
	return actor.With(ctx, id)
}

// ActorFrom is the user behind the work running in ctx, if any: set by
// TemporalRunner on the request side and restored by ActorPropagator in the
// activity. It is how an event keeps its actor_id (RFC §6.4) now that the
// activity that writes the event does not run in the request's context.
func ActorFrom(ctx context.Context) (uuid.UUID, bool) {
	return actor.From(ctx)
}

// ActorPropagator is the Temporal context propagator that carries the actor:
// from the starter's context into the workflow and into every activity (and
// child workflow) it runs. Register it on every Temporal client that starts or
// runs a flow (libs/temporal.Connect does).
type ActorPropagator struct{}

var _ workflow.ContextPropagator = ActorPropagator{}

func (ActorPropagator) Inject(ctx context.Context, w workflow.HeaderWriter) error {
	id, ok := ActorFrom(ctx)
	if !ok {
		return nil
	}
	p, err := converter.GetDefaultDataConverter().ToPayload(id.String())
	if err != nil {
		return err
	}
	w.Set(actorHeader, p)
	return nil
}

func (ActorPropagator) Extract(ctx context.Context, r workflow.HeaderReader) (context.Context, error) {
	p, ok := r.Get(actorHeader)
	if !ok {
		return ctx, nil
	}
	var s string
	if err := converter.GetDefaultDataConverter().FromPayload(p, &s); err != nil {
		return ctx, err
	}
	id, err := uuid.Parse(s)
	if err != nil {
		return ctx, nil
	}
	return WithActor(ctx, id), nil
}

func (ActorPropagator) InjectFromWorkflow(ctx workflow.Context, w workflow.HeaderWriter) error {
	v := ctx.Value(actorKey{})
	id, ok := v.(uuid.UUID)
	if !ok {
		return nil
	}
	p, err := converter.GetDefaultDataConverter().ToPayload(id.String())
	if err != nil {
		return err
	}
	w.Set(actorHeader, p)
	return nil
}

func (ActorPropagator) ExtractToWorkflow(ctx workflow.Context, r workflow.HeaderReader) (workflow.Context, error) {
	p, ok := r.Get(actorHeader)
	if !ok {
		return ctx, nil
	}
	var s string
	if err := converter.GetDefaultDataConverter().FromPayload(p, &s); err != nil {
		return ctx, err
	}
	id, err := uuid.Parse(s)
	if err != nil {
		return ctx, nil
	}
	return workflow.WithValue(ctx, actorKey{}, id), nil
}
