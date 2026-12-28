# audit-api

The audit service's admin HTTP surface (`GET/POST /api/v1/admin/failed-events...`, `GET /api/v1/admin/audit-log`, `/health/live`, `/health/ready`). Admin role required, read from the authorization entries in the auth Redis on every request (`auth.Authenticator.Require`; fail-closed: Redis down answers 503). See `core/audit/README.md` for the replay design.

| Variable | Use |
|---|---|
| `HTTP_PORT` | API port (default 8080; host 8093 in Compose) |
| `METRICS_HTTP_ADDR` | internal listener: `/metrics`, `/health/*` (never the API port; host 9104 in Compose) |
| `MONGO_URI`, `MONGO_DATABASE`, `MONGO_*_TIMEOUT` | the store (required) |
| `REDIS_AUTH_ADDR` (+ `_PASSWORD`, `_DB`; and the queues and cache addresses, every binary with Redis connects all three) | the authorization entries (required) |
| `JWT_PUBLIC_KEYS`, `JWT_ISSUER` | the access-token public keys (required) |
| `KAFKA_BROKERS`, `KAFKA_PRODUCE_TIMEOUT` | the replay producer (required); no Schema Registry needed |
| `TEMPORAL_HOST_PORT`, `TEMPORAL_NAMESPACE`, `TEMPORAL_PAYLOAD_KEY` (+ `_KEY_ID`, `_PREVIOUS_KEYS`) | the lazy Temporal client that starts a parked workflow again on replay (the payload key is required; Temporal is contacted only by such a replay) |
| `MAX_BODY_BYTES`, `HTTP_*_TIMEOUT`, `TRUSTED_PROXIES`, `HSTS_ENABLED` | as the other APIs |

`POSTGRES_*`, `MINIO_*`, `SCHEMA_REGISTRY_URL` are not used and not required (`loadConfig` in `wire.go` asks `config.LoadWith` for Redis, JWT, the Kafka brokers, MongoDB and the Temporal payload codec). Built by `core/audit/cmd/audit-api/Dockerfile`. Wiring: `wire.go` (`runtime.Main` without `WithDependencies`: no Postgres or database driver).
