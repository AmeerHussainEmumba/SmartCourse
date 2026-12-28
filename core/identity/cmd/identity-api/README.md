# core/identity/cmd/identity-api

SmartCourse's identity HTTP service; see `core/identity/README.md` for the flows.

```
go run ./core/identity/cmd/identity-api
docker compose --profile core up -d   # or containerized
```

`main.go` is `runtime.Main("identity-api", wire, options()...)`. `wire.go` builds the public router (`/auth`, `/me`, `/admin/users`) and the internal listener (`INTERNAL_API_ADDR`, default `:8190`, never published; the orchestrator calls `ActivateUser` and `ChangeRole` there with a signed, request-bound service token). It starts the workflows through `eventflow.TemporalRunner` without waiting (the activation and the role change answer 202, ADR-0048), with the client's data converter so the role change's status read can read the memo, and queues the link mails on the queues Redis (`identity:critical`), which identity-worker sends.

- `/metrics` is not on the public port; the internal metrics listener (`METRICS_HTTP_ADDR`, default `:9100`) serves it with `/health/*` (`TestIdentityAPI_MetricsOnlyOnTheInternalListener`).
- Signup needs no Temporal: with nothing listening on the Temporal address it still answers 202 (the same test).
- Two argon2 pools: hashing new passwords (verify, reset) and checking them (login).
- Connects as `svc_identity` (`POSTGRES_SEARCH_PATH=identity,public`).

## Configuration

**Required:**
- `POSTGRES_DSN` (`svc_identity`) and `POSTGRES_SEARCH_PATH=identity,public`;
- `REDIS_AUTH_ADDR`, `REDIS_QUEUES_ADDR`, `REDIS_CACHE_ADDR`;
- `JWT_PRIVATE_KEY` and `REFRESH_TOKEN_KEY` (group JWTSigner);
- `TEMPORAL_PAYLOAD_KEY`;
- `INTERNAL_API_SIGNING_KEY` (this service's own internal-API key).

**Optional:**
- `JWT_KEY_ID`, `JWT_PUBLIC_KEYS` (only while rotating), `JWT_ACCESS_TTL`, `JWT_ISSUER`, `JWT_AUDIENCE`;
- `SESSION_MAX_PER_USER`, `REFRESH_CONCURRENCY`;
- `AUTH_REDIS_WAIT_REPLICAS` (default 1), `AUTH_REDIS_WAIT_TIMEOUT`;
- `ARGON2_*`, `HTTP_PORT`, `CORS_ALLOWED_ORIGINS`, the HTTP hardening settings, `INTERNAL_API_ISSUERS`, `METRICS_HTTP_ADDR`, `OTEL_*`.

**Not read:** Kafka, Schema Registry, MinIO, MongoDB, SMTP. `config_test.go` proves the binary loads with only these and names a missing one.
