// Command course-api serves core/course/services/course, core/course/services/enrollment,
// core/course/services/progress and core/course/services/certificate's HTTP routes
// (ADR-0023). The domains stay together, not one binary each, because
// enrollment locks the `courses` row in the SAME database transaction it writes
// an enrollment row in (ADR-0012's seat-limit guarantee). Its background half
// (consumers, jobs) is cmd/course-worker; its workflows run in the orchestrator.
//
// Bootstrap is libs/runtime: config, logger, Postgres (the svc_course role) and
// Redis, telemetry, graceful shutdown. /metrics, /health/live and /health/ready
// are on the INTERNAL listener (METRICS_HTTP_ADDR), never on the public port.
package main

import (
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
)

func main() {
	runtime.Main("course-api", wire, options()...)
}

// requirements are the configuration groups this binary needs; it starts without
// the variables of any other group. It serves the HTTP API: it verifies JWTs and presigns object-store URLs; it hashes no password and reaches Kafka only through workflows (course-worker runs them).
var requirements = config.Requirements{Postgres: true, Redis: true, MinIO: true, JWT: true, TemporalCodec: true, InternalAPIServer: true}

// loadConfig is the runtime's configuration loader for this binary.
func loadConfig() (*config.Config, error) { return config.LoadWith(requirements) }

// options is the runtime configuration of this binary.
func options() []runtime.Option {
	return []runtime.Option{runtime.WithDependencies(infra.Connect), runtime.WithConfig(loadConfig)}
}
