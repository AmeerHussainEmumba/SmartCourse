// Command identity-worker is identity's background process (design:
// docs/plans/microservices-split.md §6). It runs three independent components
// side by side, built on libs/runtime so a failure in one never stops the
// others:
//
//   - temporal: the Temporal worker for the identity workflows (registration,
//     role change, profile update, first-admin bootstrap; services/identity/
//     identityflow) and their activities, plus the publish workflow and activity
//     that put each event on Kafka (libs/eventflow, ADR-0037). An event that
//     cannot be published is parked in MongoDB failed_events when MONGO_URI is
//     set (ADR-0031);
//   - token-version-reseeder: repairs the `user:tv:<id>` Redis keys after a
//     Redis flush (F-38); it used to run inside identity-api;
//   - jobs: the Asynq scheduler and servers running housekeeping (the
//     flow_results prune).
//
// /metrics, /health/live and /health/ready are on the internal listener
// (METRICS_HTTP_ADDR). Postgres and Redis are fatal readiness checks; Kafka and
// Temporal are non-fatal (a Kafka outage delays events, a Temporal outage
// delays workflows, and neither stops the process).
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
// the variables of any other group. It runs the identity workflows and publishes their events to Kafka, runs the token-version re-seeder and jobs; it signs no token and hashes no password; MONGO_URI stays optional (dead-letter parking), and the Temporal settings are optional and defaulted.
var requirements = config.Requirements{Postgres: true, Redis: true, Kafka: true, TemporalCodec: true}

// loadConfig is the runtime's configuration loader for this binary.
func loadConfig() (*config.Config, error) { return config.LoadWith(requirements) }

// options is the runtime configuration of this binary.
func options() []runtime.Option {
	return []runtime.Option{runtime.WithDependencies(infra.Connect), runtime.WithConfig(loadConfig), runtime.WithWorkflows()}
}
