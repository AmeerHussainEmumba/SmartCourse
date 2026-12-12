// Command orchestrator-worker hosts the Temporal workflows and activities of the
// publish flow (ADR-0039). It owns no data and has no database access: its
// activities call the steps a service exposes on its internal API, and it
// publishes the events those steps describe to Kafka.
//
//   - temporal: two workers on one client. The publish-flow worker runs the
//     workflows and the steps that call course-api's internal API; the publish
//     worker, with a queue and a concurrency cap of its own, runs the Kafka publish
//     activity, so a Kafka outage cannot take the slots of the steps that call the
//     services;
//   - mongo: the park sink for an event that cannot be published (MongoDB is not
//     Postgres; it is the dead-letter store, ADR-0004), optional like everywhere.
//
// /metrics, /health/live and /health/ready are on the internal listener
// (METRICS_HTTP_ADDR). Kafka, Temporal and the course internal API are non-fatal
// readiness checks: an outage of one delays work and never stops the process.
package main

import (
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
)

func main() {
	runtime.Main("orchestrator-worker", wire, runtime.WithConfig(loadConfig), runtime.WithWorkflows())
}

// requirements are the configuration groups this binary needs. There is no Postgres
// group and no Redis group: the orchestrator has no database. MONGO_URI stays
// optional (dead-letter parking).
var requirements = config.Requirements{Kafka: true, TemporalCodec: true, InternalAPIClient: true}

func loadConfig() (*config.Config, error) { return config.LoadWith(requirements) }
