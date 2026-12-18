// Command course-worker is the background half of the course service
// (docs/plans/microservices-split.md §6). It runs independent components
// beside each other; a failure in one never stops another:
//
//   - consumers: one Kafka consumer set for the user directory (identity's
//     user events, libs/eventbus);
//   - jobs: the Asynq scheduler and pool for the stale-publish release, the
//     restart of stopped archives and deletes, the unused-file cleanup and the
//     flow_results and idempotency-key pruning (libs/jobs, libs/asynqx).
//
// It hosts no Temporal worker and publishes no event: the course workflows and
// the Kafka producer belong to the orchestrator (ADR-0039). It only starts
// workflows (the release and the lifecycle restarts), as a client.
//
// Bootstrap is libs/runtime. It connects as the svc_course role (search_path
// course,public), so every unqualified flow_results and
// idempotency_keys here is the course schema's own.
package main

import (
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
)

func main() {
	runtime.Main("course-worker", wire, options()...)
}

// requirements are the configuration groups this binary needs; it starts without
// the variables of any other group. It consumes Kafka, starts workflows as a Temporal client and runs the jobs (the unused-file cleanup reads the object store); MONGO_URI stays optional (dead-letter parking).
var requirements = config.Requirements{Postgres: true, Redis: true, KafkaBrokers: true, TemporalCodec: true, MinIO: true}

// loadConfig is the runtime's configuration loader for this binary.
func loadConfig() (*config.Config, error) { return config.LoadWith(requirements) }

// options is the runtime configuration of this binary.
func options() []runtime.Option {
	return []runtime.Option{runtime.WithDependencies(infra.Connect), runtime.WithConfig(loadConfig)}
}
