// Command identity-worker is identity's background process (design:
// docs/plans/microservices-split.md §6). It runs independent components side by
// side, built on libs/runtime so a failure in one never stops the others:
//
//   - token-version-reseeder: repairs the `user:tv:<id>` Redis keys after a
//     Redis flush (F-38);
//   - jobs: the Asynq scheduler and servers running housekeeping (the
//     flow_results prune) and the pending-user sweeper, which starts the
//     activation workflow for users the API saved and could not start one for
//     (ADR-0038).
//
// It hosts no Temporal worker and publishes no event: the identity workflows and
// the Kafka producer belong to the orchestrator (ADR-0039), and the steps the
// workflows run are served by identity-api's internal listener. It only starts
// workflows, as a client.
//
// /metrics, /health/live and /health/ready are on the internal listener
// (METRICS_HTTP_ADDR). Postgres and Redis are fatal readiness checks; Temporal is
// non-fatal (an outage delays the sweeper's starts, it does not stop the process).
package main

import (
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
)

func main() {
	runtime.Main("identity-worker", wire, options()...)
}

// requirements are the configuration groups this binary needs; it starts without
// the variables of any other group. It runs the token-version re-seeder and the
// jobs and starts workflows as a client (hence the payload codec key); it signs no
// token, hashes no password and needs no Kafka; MONGO_URI stays optional
// (dead-letter parking of jobs), and the Temporal settings are optional and
// defaulted.
var requirements = config.Requirements{Postgres: true, Redis: true, TemporalCodec: true}

// loadConfig is the runtime's configuration loader for this binary.
func loadConfig() (*config.Config, error) { return config.LoadWith(requirements) }

// options is the runtime configuration of this binary.
func options() []runtime.Option {
	return []runtime.Option{runtime.WithDependencies(infra.Connect), runtime.WithConfig(loadConfig)}
}
