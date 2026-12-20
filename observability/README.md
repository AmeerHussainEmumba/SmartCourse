# observability/

Provisioning as code for the compose `observability` profile (RFC §12.3, ADR-0018). Nothing here is configured through a UI.

## Files

| Path | What it is |
|---|---|
| `prometheus/prometheus.yml` | Job `redis`: the four `redis_exporter` sidecars (`redis-<role>-exporter:9121`, label `redis`: auth, auth-standby, queues, cache; no `binary` label). One scrape job per long-running binary (ten) at `<service-name>:9100/metrics`, the internal listener (`METRICS_HTTP_ADDR`) of every container, plus Prometheus itself and rule loading. Each target carries the labels `service` (identity, course, analytics, notification, audit, orchestrator) and `binary` (identity-api, ...); the job name equals the binary. For host-run binaries use `host.docker.internal:<port>`. |
| `prometheus/rules/smartcourse.yml` | Alert rules (17): dead-letter **rate** (not existence, RFC §6.9), event publishing retried for 10 minutes (`EventPublishRetrying`) and given up on (`EventPublishFailed`, ADR-0037), a Temporal activity that keeps retrying or hangs (`ActivityRetrying`, `activity_retries_total`), consumer lag, Asynq retry growth, workflow failures, users stuck pending, 5xx ratio, DB pool saturation, scrape target down, a dead-letter record held (`DeadLetterRecordHeld`, ADR-0031 amendment), and Redis: memory above 90% of `maxmemory` on the noeviction instances (`RedisMemoryNearLimit`), `RedisDown`, the auth standby not replicating (`RedisAuthStandbyDown`) and `RedisExporterDown`, and rate-limit checks that cannot reach Redis for 5 minutes (`RateLimitRedisUnavailable`). They group by `service` / `binary`, never by a hard-coded job list. **Every threshold is a placeholder** and each rule says why. No Alertmanager is wired; see `/alerts` in Prometheus. |
| `grafana/provisioning/datasources/` | Prometheus (uid `prometheus`, default) and Jaeger (uid `jaeger`). |
| `grafana/provisioning/dashboards/` | File provider that loads every JSON in `grafana/dashboards/` into the "SmartCourse" folder. |
| `grafana/dashboards/smartcourse-overview.json` | One dashboard, 13 panels: RED per service and route, event publish attempts and delayed or lost events per service, consumer lag per group, Asynq, dead letters, events processed, workflows, DB pool per binary, scrape targets up. Each panel's description says which binaries feed it. |

## Targets

| Binary | Service | Target (compose network) | Host port (127.0.0.1) |
|---|---|---|---|
| identity-api | identity | `identity-api:9100` | 9101 |
| course-api | course | `course-api:9100` | 9102 |
| analytics-api | analytics | `analytics-api:9100` | 9103 |
| audit-api | audit | `audit-api:9100` | 9104 |
| identity-worker | identity | `identity-worker:9100` | 9111 |
| course-worker | course | `course-worker:9100` | 9112 |
| analytics-worker | analytics | `analytics-worker:9100` | 9113 |
| notification-worker | notification | `notification-worker:9100` | 9114 |
| audit-worker | audit | `audit-worker:9100` | 9116 |
| orchestrator-worker | orchestrator | `orchestrator-worker:9100` | 9117 |

All ten binaries and Temporal run under `core`. The `workflow_*` series and `event_publish_total` come from `orchestrator-worker` (host port 9117), the only process that runs workflows and publishes events; they appear once a flow has run. There is no `publishing` service label or port 9115 any more (ADR-0036).

## Which series have data

Observed on 2026-11-25 against the live ten-process stack (before `publishing-worker` was folded into `course-worker`, ADR-0036) after one registration / publish / enrollment flow (details in `docs/guides/local-stack.md`): every dashboard expression returned a successful result.

| Series | Fed by | Seen |
|---|---|---|
| `http_requests_total`, `http_request_duration_seconds` | the four APIs | yes: series for identity, course, analytics and audit (route templates; unmatched requests are `unmatched`) |
| `db_connections_in_use`, `db_connections_max` | every binary with Postgres (not audit) | yes: 7 binaries |
| `event_publish_total{event_type,outcome}` | the publish step in `orchestrator-worker` (outcomes `sent`, `retry`, `parked`, `failed`; replaces the outbox gauges, which no longer exist, ADR-0037) | not observed yet: added with the Temporal move |
| `kafka_consumer_lag{group,topic}` | the workers that own a consumer group (group id = consumer name) | yes: 16 series across analytics, course and others |
| `event_processed_total{consumer,outcome}` | the workers' consumers (`analytics-aggregator`, `audit-archiver`, `course-user-directory`, `notification-dispatcher`) | yes on 2026-11-25, when course's consumer was still `course-instructor-mirror` |
| `asynq_queue_depth`, `asynq_retry_count` | the workers that run Asynq (queue labels carry the service prefix, e.g. `notification:critical`) | yes: course and identity queues seen on 2026-11-25 |
| `workflow_started/completed/failed_total` | the Temporal workers in `orchestrator-worker` | observed with `service="publishing"` on 2026-11-25, before the fold; now expected under `service="orchestrator"` (not re-observed) |
| `dead_letter_held_records{consumer}`, `dead_letter_park_failures_total{consumer}` | the consumers, while the dead-letter sink (MongoDB) refuses a record | zero until the sink fails; alert `DeadLetterRecordHeld` |
| `activity_retries_total{activity}` | the activity interceptor of the Temporal workers in `orchestrator-worker` (`libs/temporal`): every attempt after the first | not observed yet (added 2026-12-18); empty until an activity retries |
| `redis_memory_used_bytes`, `redis_memory_max_bytes`, `redis_up`, `redis_connected_slaves`, `redis_master_link_up` | the four `redis_exporter` sidecars (job `redis`) | names checked on 2026-12-18 against `oliver006/redis_exporter:v1.90.0` and Redis 7.4 (a primary and a replica in throwaway containers); not run in the compose stack |
| `ratelimit_redis_unavailable_total` | identity-api and course-api (`libs/ratelimit`): every rate-limit check that could not reach the queues Redis (failed open or limited in process) | not observed in the stack; alert `RateLimitRedisUnavailable` |
| `dead_letter_total{consumer}` | the consumers' dead-letter sinks, and the workers' parking of an Asynq job that used its retries (`consumer="job:<task type>"`) | no series until an event is parked (none was) |

## Exposure of `/metrics`

`/metrics` has **no authentication** (Prometheus scrapes it). It exposes route templates, counters and process statistics, not request data, but it still reveals the API surface and load. Every binary serves it on its own internal listener (`METRICS_HTTP_ADDR`, `:9100` in the containers), **never on the public API port** (checked: `GET :8090..8093/metrics` answers 404). Compose publishes the listeners on `127.0.0.1` only. A real deployment must keep them on the internal network or filter them at the ingress.

## Tracing

Every binary exports OTLP/HTTP to `jaeger:4318` (`OTEL_EXPORTER_OTLP_ENDPOINT` in compose). Jaeger is in the `observability` profile: without it the endpoint is unreachable, spans are dropped, one WARN per minute is logged and nothing else changes (observed: the `opentelemetry error` warnings in the logs of a stack started without Jaeger). Probe routes (`/metrics`, `/health/*`) are not traced. Look up a trace at http://localhost:16686 or `GET /api/traces/<trace-id>`; the trace id is in the access log (`trace_id`) and, for events a request caused, in the event envelope's `trace_id` (taken from the publish step's span; the trace travels through Temporal, not an outbox row).

Logs are JSON lines (slog). The correlation keys are `trace_id`, `span_id`, `event_id` and `job_id`, each at most once per line. One INFO line per unit of work: the access line per request, `event handled` per event and consumer (consumer, event_type, event_id, event_seq, duration_ms), `job completed` per Asynq job (type, queue, duration_ms, job_id). The publish step logs a WARN `event publish will be retried` per retried attempt and an ERROR when it parks or cannot park an event. `docker compose logs | grep <trace_id>` follows one request into the workers.

## Verified, and not

Verified on 2026-11-25 (disposable compose project `sc-split`, images built from the working tree, removed with `down -v` afterwards): `promtool check config` passed from the pinned `prom/prometheus:v3.16.0` image (config plus the 9 rules that existed then; there are now 10, with `DeadLetterRecordHeld`); Prometheus listed all ten application targets UP with their `service` and `binary` labels (plus itself); all 9 rules loaded with health ok (none firing); 18 of the dashboard's 19 expressions returned `success` against Prometheus (the 19th, the p95-by-route panel, was edited afterwards to add `service` to its `sum by`; that edit was not re-run); Grafana provisioned the SmartCourse folder; Jaeger received traces from identity-api, course-worker and analytics-worker (it was started after the flow, so only later requests were traced).

Verified on 2026-12-18: `promtool check config` (16 rules) and a throwaway `promtool test rules` file (not committed; the repository has no rule tests) in which `ActivityRetrying` fired for a steadily retrying activity and not for `PublishEvent` or a two-retry blip, `RedisMemoryNearLimit` fired for queues at 98% and not for the cache at 100% or an instance without `maxmemory`, and `RedisAuthStandbyDown` fired when the primary lost its replica; `docker compose config -q` passed. Not verified then: the exporters inside the compose stack. *(Verified later on 2026-12-18: on the first compose run of the redesigned build all four Redis exporters and the ten binaries were Prometheus targets and up, 15 targets with Prometheus itself; `docs/guides/local-stack.md`.)*

Not verified: panels rendered in a browser; any alert firing (none was triggered); Alertmanager (not wired); tail sampling; *(the trace across Temporal (client, workflow, activities), the Kafka publish, the consumers and the delivery job, once listed here, is verified by the E2E scenario E02 on the ten-binary topology, `test/e2e/scenarios_trace_e2e_test.go`: one trace id, one parent/child tree)*; behaviour under load; the `ScrapeTargetDown` case for an absent target; anything on the topology after `publishing-worker` was folded into `course-worker` (ADR-0036) and the outbox was replaced by workflows (ADR-0037): the dashboard and rules were edited (the two outbox panels and alerts were replaced by `event_publish_total` ones), not re-run.

## Starting

```sh
make dev-observability          # workflow profile + Prometheus, Grafana, Jaeger, Kafka UI, pgAdmin, Redis Commander, Mongo Express
# or everything: make dev-full
# only the four observability services on top of a running stack:
docker compose --profile observability up -d prometheus grafana jaeger kafka-ui pgadmin redis-commander mongo-express
```

Stop with `docker compose stop <service>`. Avoid `down -v`: it deletes the local data volumes.

## URLs (all bound to 127.0.0.1)

| Service | URL |
|---|---|
| Grafana | http://localhost:3001 (local default login admin / admin) |
| Prometheus | http://localhost:9090 (`/alerts`, `/targets`) |
| Jaeger UI | http://localhost:16686 (OTLP: `:4317` gRPC, `:4318` HTTP) |
| Mailpit UI / API | http://localhost:8025 (SMTP on `localhost:1025`) |
| Schema Registry | http://localhost:8081/subjects |
| Kafka (host listener) | `localhost:29092` |
| Kafka UI | http://localhost:8094 (read-only: topics, decoded events and headers including `traceparent`, consumer groups and lag) |
| pgAdmin | http://localhost:8095 (Postgres; no login page, the `smartcourse` server is preloaded from `observability/pgadmin/servers.json`; expand Servers, then Schemas to see each service's schema) |
| Redis Commander | http://localhost:8096 (read-only key browser) |
| Mongo Express | http://localhost:8097 (read-only; the `smartcourse` database holds `failed_events` and the audit data) |

Kafka, the Schema Registry and MongoDB are in the `core` profile. Topics (`identity.events`, `course.events`, `enrollment.events`, `resync.events` and one `retry.<consumer>` topic per consumer) are created by the one-shot `kafka-init` service (idempotent). Each topic's partitions and retention come from `scripts/kafka-topics.conf` (3 partitions and 7 days each); `KAFKA_TOPIC_REPLICATION_FACTOR` and `KAFKA_MIN_INSYNC_REPLICAS` (default 1 each) come from the environment. These apply only when a topic is first created; to grow an existing topic use `kafka-topics.sh --alter`.

## Adding a dashboard

1. Build or edit it in Grafana, then Share > Export > "Export for sharing externally" (or copy the JSON model).
2. Save it as `grafana/dashboards/<name>.json` with a unique `uid` and datasource `{"type":"prometheus","uid":"prometheus"}`.
3. Grafana rescans every 30 s. Dashboards are read-only in the UI (`allowUiUpdates: false`), so changes go through this directory.
4. Use only the fixed metric names from RFC §12.3, route templates (never raw ids) as label values, and group by `service` or `binary`, not by a hard-coded job name.
