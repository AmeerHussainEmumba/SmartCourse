package harness

import (
	"fmt"
	"strings"
)

// The ten service binaries (docs/plans/microservices-split.md section 2, ADR-0039).
// identity-admin is a CLI, not a process of the stack: Start runs it once.
const (
	IdentityAPI        = "identity-api"
	IdentityWorker     = "identity-worker"
	CourseAPI          = "course-api"
	CourseWorker       = "course-worker"
	AnalyticsAPI       = "analytics-api"
	AnalyticsWorker    = "analytics-worker"
	NotificationWorker = "notification-worker"
	AuditAPI           = "audit-api"
	AuditWorker        = "audit-worker"
	// OrchestratorWorker hosts every workflow (publish, course, identity) and calls the
	// services' internal APIs.
	OrchestratorWorker = "orchestrator-worker"
)

// Binaries lists the ten binaries in start order.
var Binaries = []string{
	IdentityAPI, IdentityWorker, CourseAPI, CourseWorker, OrchestratorWorker, AnalyticsAPI, AnalyticsWorker,
	NotificationWorker, AuditAPI, AuditWorker,
}

// spec says what one binary reads. The environment a process gets is built
// from these flags and nothing else, so it is exactly the configuration table
// of that binary (env.example section 2 and the cmd README): a variable a
// binary does not read is never set, and a binary that lost a required one in
// a refactor fails its start here as it would in production.
type spec struct {
	// schema is the Postgres schema and role ("identity" -> svc_identity,
	// search path "identity,public"); "" for a binary with no Postgres.
	schema string
	api    bool // serves the public API on HTTP_PORT
	redis  bool
	jwt    bool // JWT_PUBLIC_KEYS and JWT_ISSUER (identity-api also signs)
	argon  bool // cheap ARGON2_* so a scenario can register dozens of users
	minio  bool // MINIO_* (course-api and course-worker): required config; unreachable (F9 relies on it)
	kafka  bool // KAFKA_BROKERS
	// registry adds SCHEMA_REGISTRY_URL (the audit binaries never talk to it).
	registry bool
	mongo    bool
	smtp     bool
	// temporal adds the Temporal host, namespace and both service task queues
	// (the API starts a workflow on its service's queue, the worker runs the
	// workflow and its activities from it).
	temporal bool
	// internalServer exposes the steps the orchestrator calls on INTERNAL_API_ADDR
	// (course-api, identity-api, analytics-api and notification-worker, each on
	// its own address with its own signing key); internalClient calls them (the
	// orchestrator, which holds every service's key).
	internalServer bool
	internalClient bool
	// groups is how many Kafka consumer groups the process starts: its
	// readiness waits for that many "kafka consumer started" log lines.
	groups int
	// pgConns is POSTGRES_MAX_OPEN_CONNS (every consumer group runs up to four handlers, and
	// the worker runs up to TEMPORAL_MAX_CONCURRENT_ACTIVITIES database steps).
	pgConns int
}

var specs = map[string]spec{
	IdentityAPI:        {schema: "identity", api: true, redis: true, jwt: true, argon: true, temporal: true, internalServer: true, pgConns: 8},
	IdentityWorker:     {schema: "identity", redis: true, mongo: true, temporal: true, smtp: true, pgConns: 20},
	CourseAPI:          {schema: "course", api: true, redis: true, jwt: true, minio: true, temporal: true, internalServer: true, pgConns: 8},
	CourseWorker:       {schema: "course", redis: true, minio: true, kafka: true, registry: true, mongo: true, temporal: true, groups: 1, pgConns: 30},
	OrchestratorWorker: {kafka: true, registry: true, mongo: true, temporal: true, internalClient: true},
	AnalyticsAPI:       {schema: "analytics", api: true, redis: true, jwt: true, mongo: true, internalServer: true, pgConns: 8},
	AnalyticsWorker:    {schema: "analytics", redis: true, kafka: true, registry: true, mongo: true, groups: 1, pgConns: 20},
	NotificationWorker: {schema: "notification", redis: true, kafka: true, registry: true, mongo: true, smtp: true, internalServer: true, groups: 1, pgConns: 20},
	AuditAPI:           {api: true, redis: true, jwt: true, kafka: true, mongo: true, temporal: true}, // temporal: a replay of a parked course side starts it again
	AuditWorker:        {kafka: true, mongo: true, groups: 1},
}

// internalTargets are the services the orchestrator calls: the NAME of its
// INTERNAL_API_<NAME>_* variables and the binary serving that internal API.
var internalTargets = []struct{ name, binary string }{
	{"COURSE", CourseAPI}, {"IDENTITY", IdentityAPI}, {"ANALYTICS", AnalyticsAPI}, {"NOTIFICATION", NotificationWorker},
}

// ConsumerGroups are the Kafka consumer groups of the system, one per
// consumer name (RFC 6.5), each owned by one binary's process.
var ConsumerGroups = []string{
	"analytics-aggregator", "audit-archiver", "course-user-directory", "notification-dispatcher",
}

// ConsumerOwner is the binary whose process runs a consumer group.
var ConsumerOwner = map[string]string{
	"analytics-aggregator":    AnalyticsWorker,
	"audit-archiver":          AuditWorker,
	"course-user-directory":   CourseWorker,
	"notification-dispatcher": NotificationWorker,
}

// RetryTopic is the topic a consumer reads replayed events from.
func RetryTopic(consumer string) string { return "retry." + consumer }

// envFor builds the environment of one binary. httpPort is the API port (0 for
// a binary with no API), metricsPort its internal listener.
func (s *Stack) envFor(name string, httpPort, metricsPort int) []string {
	sp := specs[name]
	env := []string{
		"APP_ENV=development",
		"LOG_LEVEL=info",
		fmt.Sprintf("METRICS_HTTP_ADDR=127.0.0.1:%d", metricsPort),
	}
	if s.Jaeger != nil {
		env = append(env, "OTEL_EXPORTER_OTLP_ENDPOINT="+s.Jaeger.OTLPEndpoint, "OTEL_TRACES_SAMPLER_ARG=1")
	}
	if sp.schema != "" {
		// The binary's own role: it can reach its own schema and nothing else.
		env = append(env,
			"POSTGRES_DSN="+s.serviceDSN[sp.schema],
			"POSTGRES_SEARCH_PATH="+sp.schema+",public",
			fmt.Sprintf("POSTGRES_MAX_OPEN_CONNS=%d", sp.pgConns),
		)
	}
	if sp.redis {
		// One test Redis stands in for the auth, queues and cache instances.
		env = append(env, "REDIS_AUTH_ADDR="+s.authRedisAddr(), "REDIS_QUEUES_ADDR="+s.redisAddr, "REDIS_CACHE_ADDR="+s.redisAddr)
	}
	if sp.jwt {
		env = append(env, "JWT_PUBLIC_KEYS="+s.jwtPublic, "JWT_ISSUER=smartcourse-e2e", "AUTH_REDIS_WAIT_REPLICAS="+s.authWaitReplicas())
		if name == IdentityAPI {
			env = append(env, "JWT_KEY_ID=e2e", "JWT_PRIVATE_KEY="+s.jwtSeed, "REFRESH_TOKEN_KEY="+s.refreshKey)
		}
	}
	if sp.argon {
		env = append(env, "ARGON2_MEMORY_KIB=8192", "ARGON2_ITERATIONS=1", "ARGON2_PARALLELISM=1")
	}
	if sp.minio {
		// No object store runs: the clients are lazy, so any endpoint boots.
		// A lesson with an asset (F9) fails VerifyAssets; a course delete's
		// file step finds nothing to reach.
		env = append(env, "MINIO_ENDPOINT=http://127.0.0.1:1", "MINIO_ACCESS_KEY_ID=e2e", "MINIO_SECRET_ACCESS_KEY=e2e-secret-key")
	}
	if sp.kafka {
		env = append(env, "KAFKA_BROKERS="+strings.Join(s.Kafka.Brokers, ","))
	}
	if sp.registry {
		env = append(env, "SCHEMA_REGISTRY_URL="+s.RegistryURL)
	}
	if sp.mongo {
		env = append(env, "MONGO_URI="+s.MongoURI)
	}
	if sp.smtp {
		host, port, _ := strings.Cut(s.Mailpit.SMTPAddr, ":")
		env = append(env, "SMTP_HOST="+host, "SMTP_PORT="+port)
		// A delivery whose Asynq task was lost (a scenario flushes Redis) is
		// re-queued after NOTIFICATION_REQUEUE_AFTER: 5m by default, longer than
		// a scenario waits for its mail. 20s keeps recovery inside the waits;
		// an extra enqueue is harmless (the delivery's claim lets one task send).
		env = append(env, "NOTIFICATION_REQUEUE_AFTER=20s")
	}
	if sp.temporal {
		env = append(env, "TEMPORAL_PAYLOAD_KEY="+s.payloadKey, "TEMPORAL_PAYLOAD_KEY_ID=e2e",
			"TEMPORAL_HOST_PORT="+s.TemporalAddr, "TEMPORAL_NAMESPACE=default", "TEMPORAL_COURSE_TASK_QUEUE="+s.courseQueue, "TEMPORAL_IDENTITY_TASK_QUEUE="+s.identityQueue,
			"TEMPORAL_PUBLISH_FLOW_TASK_QUEUE="+s.publishFlowQueue, "TEMPORAL_PUBLISH_TASK_QUEUE="+s.publishQueue)
	}
	if sp.internalServer {
		env = append(env, "INTERNAL_API_ADDR="+s.internalAddrs[name], "INTERNAL_API_SIGNING_KEY="+s.internalKeys[name], "INTERNAL_API_KEY_ID=e2e")
	}
	if sp.internalClient {
		// INTERNAL_API_<NAME>_URL and that service's own key, per service called.
		for _, tg := range internalTargets {
			prefix := "INTERNAL_API_" + tg.name + "_"
			env = append(env, prefix+"URL=http://"+s.internalAddrs[tg.binary],
				prefix+"SIGNING_KEY="+s.internalKeys[tg.binary], prefix+"KEY_ID=e2e")
		}
	}
	if sp.api {
		env = append(env, fmt.Sprintf("HTTP_PORT=%d", httpPort),
			// The services see the test as a loopback proxy and believe the
			// X-Forwarded-For each request carries (see ipSeq in api.go), so the
			// per-IP rate limits on register and login do not throttle the suite.
			"TRUSTED_PROXIES=127.0.0.1")
	}
	// Options, most general first: a binary's own override wins.
	if strings.HasSuffix(name, "-worker") {
		env = mergeEnv(env, s.opts.WorkerEnv)
	}
	if strings.HasSuffix(name, "-api") {
		env = mergeEnv(env, s.opts.APIEnv)
	}
	return mergeEnv(env, s.opts.BinaryEnv[name])
}

// authRedisAddr is REDIS_AUTH_ADDR: Options.AuthRedisAddr when set, else the
// one test Redis that also stands in for the queues and cache instances.
func (s *Stack) authRedisAddr() string {
	if s.opts.AuthRedisAddr != "" {
		return s.opts.AuthRedisAddr
	}
	return s.redisAddr
}

// authWaitReplicas is AUTH_REDIS_WAIT_REPLICAS: 1 with a standby to wait for.
func (s *Stack) authWaitReplicas() string {
	if s.opts.AuthRedisAddr != "" {
		return "1"
	}
	return "0"
}

// mergeEnv appends over, so a later KEY=value wins (the last duplicate is the
// one a process sees).
func mergeEnv(env []string, over map[string]string) []string {
	for k, v := range over {
		env = append(env, k+"="+v)
	}
	return env
}
