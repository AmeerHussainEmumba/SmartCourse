# core/course

The course service: categories, courses and their versions, the public catalogue, enrollment, progress and certificates. One Go module, two binaries, one Postgres schema.

> **Redesign in progress (PR 3 of the schema redesign).** The schema was rebuilt (`migrations/course/000001_course`) and this PR brings back authoring, the catalogue and categories. Publish returns in PR 4, enrollment, progress and certificates in PR 5, archive, unarchive and delete in PR 6. Until then those routes and workflows do not exist.

| Binary | What it is |
|---|---|
| `cmd/course-api` | The public HTTP API (below) and an internal listener for the orchestrator's steps (none registered until PR 4). |
| `cmd/course-worker` | The Kafka consumer (`course-user-directory`) and the scheduled housekeeping. It runs no Temporal worker and publishes no events (ADR-0039). |

Both boot through `libs/runtime` and serve `/metrics`, `/health/live` and `/health/ready` on the INTERNAL listener (`METRICS_HTTP_ADDR`, default `:9100`). `course-api` also serves its public health routes on the API port, and never `/metrics`.

## Routes (course-api, `/api/v1`)

| Route | Who | What |
|---|---|---|
| `GET /categories` | anyone | the categories, by name |
| `POST /admin/categories`, `DELETE /admin/categories/{id}` | admin | create (names unique ignoring case); delete moves the courses to `Misc`, which cannot be deleted |
| `GET /courses`, `GET /courses/search?q=` | anyone | live, unarchived courses as cards with seat counts; keyset cursors; filters `category_id`, `level` |
| `GET /courses/{id-or-slug}` | anyone / owner / admin | a UUID from a signed-in instructor or admin is the owner's view (live and draft, with ids); anything else is the public outline, with lesson content and asset keys only for the owner, admins and enrolled (not withdrawn) students. Slugs never parse as UUIDs and are never `search` (made `search-course`). |
| `POST /courses` (Idempotency-Key) | instructor | a course and its first draft; the slug comes from the title. The answer is read inside the creating transaction, so a course that committed always answers 201 (and its Idempotency-Key is kept) |
| `PATCH /courses/{id}` | owner | category and enrollment limit, replaced together: `category_id` is required and an omitted or null `enrollment_limit` means no limit |
| `POST`, `PATCH /courses/{id}/draft` | owner | a draft copied from live (keys kept); the draft's title, description, level |
| `POST /courses/{id}/modules`, `PATCH`, `DELETE /modules/{id}`, `POST /modules/{id}/lessons`, `PATCH`, `DELETE /lessons/{id}` | owner | draft content; positions stay 0..n-1, a moved lesson keeps its `lesson_key`; every edit answers 409 while a publish runs on the draft. An omitted `position` on POST adds at the front (0); a position past the end appends. On `PATCH /lessons/{id}`, `module_id` of another module without a `position` moves the lesson to that module's end; its own module without a `position` leaves it in place |
| `POST /courses/{id}/prerequisites`, `DELETE .../{prerequisiteId}` | owner | prerequisites must be published, not archived, and make no cycle |
| `GET /courses/{id}/students` | owner | active students, newest first, names from `user_directory` |
| `POST /assets/upload-url` | owner | a presigned PUT for `courses/{id}/assets/{uuid}.{ext}` |

Not the owner answers 404; admins may read the owner's view but never change it.

User text that Postgres cannot store (a NUL character, bytes that are not UTF-8, a `\u0000` escape or a lone surrogate in lesson content), lesson content nested deeper than 32 levels, and content whose stored jsonb text reaches 64 KB are a 400 `validation_failed`, never a 503; in a public slug they are a 404. A request body is checked before any lookup, so a bad body answers the same for every id.

## Data and independence

Both binaries connect as the Postgres role `svc_course` (`POSTGRES_DSN`, `POSTGRES_SEARCH_PATH=course,public`). The service owns `course.*`: categories, courses, course_prerequisites, course_versions (one `live` and one `draft` slot per course), modules, lessons, enrollments, lesson_progress, certificates, user_directory, flow_results, idempotency_keys and the `event_seq` sequence. The schema has no foreign key into another schema: names come from `course.user_directory`, fed by identity's events. The service imports no other service, only `libs/*` (`scripts/check-module-graph.sh`).

Locking: lock in its own statement, then read; one order everywhere (advisory course locks in id order, then courses, then versions, then child rows).

## Events

| Direction | Event | Where |
|---|---|---|
| consumes | `identity.user_activated`, `identity.user_role_changed` (full-state) | consumer `course-user-directory`: upserts the name, guarded by `last_event_seq`, so a late or repeated event changes nothing. It is a keyed handler (`delivery.NewKeyedHandler`) and writes no `processed_events` marker; the course schema has no `processed_events` table. A suspended or deleted user's row stays (certificates still need the name). |

The course events come back with their workflows (PRs 4 to 6). Each consumer name is its own Kafka consumer group and also reads `retry.<consumer-name>`.

## Jobs (course-worker, Asynq on the low queue)

| Job | Interval config |
|---|---|
| Idempotency-Key pruning (24 h after `created_at`, 5000 rows a batch) | `JOBS_IDEMPOTENCY_PRUNE_INTERVAL` (1 h) |
| `flow_results` pruning | `JOBS_PRUNE_INTERVAL` (1 h); `FLOW_RESULTS_RETENTION` |

## Layout

Folders are by role first, then by subject.

```
core/course/
├── cmd/course-api/, cmd/course-worker/   entry points: main.go, wiring and the Dockerfile
├── controllers/v1/<subject>/             routes (category, course)
├── handlers/v1/<subject>/                HTTP handlers (category, catalogue, course); handlers/v1/request.go holds the shared helpers
├── handlers/internalapi/                 the internal routes the orchestrator calls (empty until PR 4)
├── services/<subject>/                   business logic (category, catalogue, course)
├── repository/<subject>/                 database access (category, catalogue, course, directory)
├── consumers/directory/                  the user-directory consumer
├── jobs/                                 scheduled jobs
├── clients/objectstore/                  S3/MinIO client for upload URLs
├── domain/                               business types and errors
├── api/v1/                               request and response JSON types
├── mappers/                              domain to api/v1 conversions
└── test/                                 coursetest (setup and seed helpers), miniotest (MinIO container)
```

Dependencies point one way: controllers → handlers → services → repository → domain; handlers never import a repository (`.golangci.yml`, depguard).

## Run

```
go run ./core/course/cmd/course-api
go run ./core/course/cmd/course-worker
docker build -f core/course/cmd/course-api/Dockerfile .
docker build -f core/course/cmd/course-worker/Dockerfile .
```

Config is `libs/config` (see `env.example`). The worker needs Postgres, Redis and the Kafka brokers at start-up (it exits with a message naming the missing piece; it needs no Schema Registry, since it publishes nothing), and optionally MongoDB (`MONGO_URI`, dead-letter parking). MinIO (upload URLs) is `course-api`'s concern; without it `POST /assets/upload-url` answers 503.

## Tests

`go test ./...` (unit) and `go test -race -tags=integration -count=1 ./...` (Docker: Postgres, Redis, Kafka, MongoDB, MinIO, all through `libs/testenv`). Service tests run as the real role: `env.DB = env.ServiceDB(t, "course")`, so a test that touched another schema, or an unqualified table of another service, would fail. `test/coursetest` makes courses and live versions without the publish workflow (until it returns in PR 4). The cross-service paths are container E2E tests, not in this module.
