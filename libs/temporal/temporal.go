// Package temporal builds the Temporal client. It is its own package, apart
// from libs/infra, so that analytics, notification and audit-worker, which
// never touch Temporal, don't link the Temporal SDK. The course and identity
// binaries import it (ADR-0037), and audit-api, which starts a parked
// workflow again when an admin replays it.
package temporal

import (
	"fmt"

	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Connect builds a Temporal client for course-api (to start the publish
// workflow) and worker (to run it). client.NewLazyClient, not client.Dial:
// Dial eagerly contacts the server and fails if it's unreachable, which
// would make course-api's boot depend on Temporal for catalogue/detail/CRUD
// routes that have nothing to do with it. A lazy client defers that
// connection to the first actual publish, matching ADR-0009's own stated
// consequence — "Temporal down means publishing unavailable — though
// nothing else is affected."
//
// Every payload and failure message the client (and the worker built on it)
// sends is encrypted by the payload codec when the configuration carries a key
// (ADR-0038 (c), codec.go). This is the one place a production client is built.
func Connect(cfg *config.Config) (temporalclient.Client, error) {
	ints, err := interceptors() // none unless Observe was called (observability.go)
	if err != nil {
		return nil, err
	}
	codec, err := CodecFromConfig(cfg.Temporal)
	if err != nil {
		return nil, fmt.Errorf("build temporal payload codec: %w", err)
	}
	c, err := temporalclient.NewLazyClient(WithCodec(temporalclient.Options{
		HostPort:     cfg.Temporal.HostPort,
		Namespace:    cfg.Temporal.Namespace,
		Interceptors: ints,
		// Carries the authenticated user from the request that starts a flow to
		// its activities, so events keep their actor_id (libs/eventflow).
		ContextPropagators: []workflow.ContextPropagator{eventflow.ActorPropagator{}},
	}, codec))
	if err != nil {
		return nil, fmt.Errorf("build temporal client: %w", err)
	}
	return c, nil
}
