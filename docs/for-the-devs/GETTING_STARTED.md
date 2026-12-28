# Getting started

SmartCourse is a backend for a course platform: instructors create and publish courses, students enrol and track progress, and the system issues certificates, sends mail and keeps analytics. It is written in Go.

This page takes you from a fresh laptop to a running system and your first passing test, and explains just enough of the design to start making changes. Everything here describes how the project works today. If something on this page is wrong, fix it in the same change that made it wrong.

## 1. Install

- **Go 1.26 or newer.** Check with `go version`. The modules ask for 1.26.12; an older Go downloads that version by itself.
- **Docker with Compose v2.** Check with `docker compose version`. Give Docker Desktop about 8 GB of memory.
- **make** and **git**.

You do not need to know Go well to start. If you are new to it, work through [A Tour of Go](https://go.dev/tour/) first. Three habits of the language show up everywhere in this code:

- Functions that can fail return an `error` as the last value, and the caller checks it.
- `context.Context` is the first parameter of almost every function. It carries cancellation and request-scoped values such as the request id.
- An interface is declared by the code that uses it, not by the code that implements it. This is how one package avoids importing another.

## 2. Run the system

```bash
git clone <repo-url> SmartCourse && cd SmartCourse
cp env.example .env     # used by the Makefile and by anything you run natively
make dev-workflow       # builds and starts everything; the first run takes several minutes
make migrate-up         # creates the database tables and the per-service database roles
make seed               # creates an admin and sample data; safe to run again
```

`make dev-workflow` starts the infrastructure (Postgres, Redis, Kafka, MongoDB, MinIO, Mailpit, Temporal), all ten of the project's long-running programs, the Temporal UI and a Swagger UI. `make seed` creates the first admin, then fills the system with instructors, courses (draft, published and archived), students and progress through the real HTTP API.

Check that it is up. Each command should answer HTTP 200:

```bash
curl -i localhost:8090/health/ready   # identity-api
curl -i localhost:8091/health/ready   # course-api
curl -i localhost:8092/health/ready   # analytics-api
curl -i localhost:8093/health/ready   # audit-api
```

Log in as a seeded student (every seeded account uses the password `SeedPass123!`, which is for local use only):

```bash
curl -X POST localhost:8090/api/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"student1@smartcourse.dev","password":"SeedPass123!"}'
```

The answer holds an access token and a refresh token. List the courses:

```bash
curl localhost:8091/api/v1/courses
```

The local admin account is `admin@smartcourse.local` with the password `change-me-admin-password`.

### Where to look while it runs

| Address | What it is |
|---|---|
| http://localhost:8089 | Swagger UI for every endpoint. Click "Authorize" and paste an access token to call protected routes |
| http://localhost:8025 | Mailpit, where the mail the system sends (welcome, enrolment, certificate) arrives |
| http://localhost:8088 | Temporal UI (`make dev-workflow` and above), to watch a course publish, an enrollment or a registration run, and to find an event that is still being retried |
| http://localhost:9003 | MinIO console, the object store for lesson assets |

`make dev-observability` adds Prometheus (http://localhost:9090), Grafana (http://localhost:3001), Jaeger (http://localhost:16686) and Kafka UI (http://localhost:8094), a read-only browser for the Kafka topics, the events on them and each consumer's lag. The same profile has pgAdmin (http://localhost:8095, Postgres; no login, the `smartcourse` server is preloaded), Redis Commander (http://localhost:8096, read-only) and Mongo Express (http://localhost:8097, read-only), so no desktop database client is needed. Postgres is on port 5433 and Redis on 6380 so they do not collide with copies already on your machine. The full port list and the other start-up profiles are in `docs/guides/local-stack.md`.

### Stop and reset

```bash
make dev-down             # stop the containers, keep the data
docker compose down -v    # stop and delete all local data: a full reset
```

## 3. Run the tests

```bash
make test               # unit tests; fast, no Docker
make test-race          # the same with the race detector (CI always uses it)
make test-integration   # integration and concurrency tests; needs Docker
make test-e2e           # whole-system scenarios; needs Docker and takes about 15 minutes
```

Running `go test ./...` at the repository root tests nothing, because the repository is many separate Go modules and Go does not cross module boundaries. The `make` targets run the command in every module. To test one module, go into it:

```bash
cd core/course && go test -race -tags=integration ./...
```

Integration tests start real Postgres, Redis and other containers; they do not mock the database, because constraints, transactions and lock contention are what needs checking. On a busy machine one can fail while Docker is still starting a container. Run that single test again before suspecting your code.

`make lint` runs golangci-lint in every module, so install golangci-lint first. Read `docs/guides/testing.md` before you write a new test: it lists every existing test and says which tier a new one belongs in.

### What CI runs for your pull request

CI runs only what your change can affect. A change to one service runs that service's module; a change under `libs/` also runs every module that depends on it; a change to shared files such as `Makefile`, `scripts/` or compose runs everything; a docs-only change runs only the cheap guards. To preview your selection:

```bash
git diff --name-only origin/main... | scripts/ci-select.sh --files -
```

The full rules are in `docs/guides/ci.md`.

## 4. How the system is laid out

**Five services and an orchestrator, each its own Go module under `core/`.** A service imports only code from `libs/`, never another service, and a service never calls another one: services learn about each other's changes only through Kafka events, and the only caller of a service's internal HTTP API is the orchestrator.

| Service | Programs | What it does |
|---|---|---|
| `identity` | `identity-api` (8090), `identity-worker`, `identity-admin` | Registration, login, tokens, roles. `identity-admin` is a command-line tool that creates the first admin, because the HTTP API cannot |
| `course` | `course-api` (8091), `course-worker` | Courses, modules, lessons, assets, publishing (the orchestrator runs the Temporal workflows for publishing, enrolment, progress, archiving and certificates and calls `course-api`'s internal API; `course-worker` runs the consumers and jobs), enrolment, progress, certificates, search |
| `analytics` | `analytics-api` (8092), `analytics-worker` | Read-only statistics built from events |
| `notification` | `notification-worker` | Sends mail when events arrive; it has no API |
| `audit` | `audit-api` (8093), `audit-worker` | Archives every event; lists and replays events that failed processing (admin only) |
| `orchestrator` | `orchestrator-worker` | Runs every Temporal workflow (publishing, enrolment, progress, archiving, certificates, the identity flows and the twice-daily stats check). Its steps are HTTP calls to the services' internal APIs, and it is the only program that publishes events to Kafka. It has no database |

An `-api` program answers HTTP requests and, on a separate internal listener, serves the workflow steps the orchestrator calls. A service's `-worker` program does the background work: it consumes events and runs scheduled jobs. No service program publishes events; `orchestrator-worker` does.

**Where things live:**

| Folder | Contents |
|---|---|
| `core/<name>/` | One service (or the orchestrator). Folders are by role, then by subject: `controllers/v1/<subject>/` (routes), `handlers/v1/<subject>/` (HTTP), `handlers/internalapi/` (the steps the orchestrator calls), `services/<subject>/` (business logic and transactions), `repository/<subject>/` (the only code that touches the database), `consumers/`, `jobs/`, `domain/` (entities), `api/v1/` (request and response types). `core/course/README.md` shows the layout |
| `libs/` | Shared building blocks, one Go module each: `auth`, `db`, `config`, `eventbus`, `eventflow`, `eventing`, `kafka` and others. `libs/README.md` lists them |
| `migrations/<service>/` | The database schema as numbered SQL files. The constraints in them are the business rules |
| `api/openapi.yaml` | The description of the public HTTP API |
| `test/e2e/` | The whole-system scenarios |
| `tools/seed/` | The program behind `make seed` |
| `docs/` | The design documents (section 7) |

**The database.** There is one Postgres database with one schema per service (`identity`, `course`, `analytics`, `notification`), and each schema has its own login role. A service can read and write only its own schema; a query across schemas fails with `permission denied`. When a service needs another service's data, it keeps a small copy fed by events.

**How a change travels.** When a request changes something that other services care about, the API starts a Temporal workflow and answers 202 at once, with a `Location` header naming a status read (ADR-0048). The workflow's first step is the service's own database transaction, which makes the change and describes the event. The client polls the status read, which answers 200: pending while the workflow runs, then the new state, or rejected with a reason code. The workflow then hands the event to a separate publish step that sends it to Kafka and retries, without a limit, until Kafka accepts it, so a Kafka outage delays events and loses none. `orchestrator-worker` runs every workflow (`core/orchestrator/workflows`, with names and inputs in `libs/contracts`); each step is an HTTP call to the owning service's internal API, and the publish to Kafka is the orchestrator's own step (`libs/eventflow`). Consumers in other services react to the event, for example by sending an email, issuing a certificate or updating a statistic. This is why enrolling answers at once even though several things follow from it.

## 5. Four ideas that explain the code

Code that ignores these can look fine in review and still be wrong.

1. **Change and event travel in one workflow.** Writing to the database and then publishing to Kafka are two separate steps, and a crash between them loses the event. The change is a step of a Temporal workflow (run by the orchestrator, which calls the owning service's internal API), and the step returns the event to a detached publish workflow that is the only thing that talks to Kafka: if the workflow cannot start, nothing was committed; if it starts, Temporal keeps retrying until both happened. The database step is safe to repeat (`step.Run`, in `libs/eventflow/step`, stores its result in the service's `flow_results` table), and consumers absorb a duplicate event. The costs: Temporal is in the write path (with it down, those writes answer 503), and a long Kafka outage under load piles up pending publishes in Temporal's database. See ADR-0037 (which replaced the outbox of ADR-0006) in `docs/adr/smartcourse-adr.md`.
2. **Consumers must tolerate repeats.** An event can be delivered more than once. Each consumer is idempotent by its own keys, in the same transaction as its effect: a copy table skips an event whose `event_seq` is not newer than the row's `last_event_seq`, and a keyed insert uses `ON CONFLICT DO NOTHING`, so a second delivery does nothing (there is no `processed_events` table).
3. **Facts versus derived data.** What a user states about their own account ("I am enrolled", "I finished this lesson") is committed in a transaction and correct immediately. Counts, dashboards and search results are derived from it and may lag by a few seconds.
4. **Locks belong in the database.** The service runs as several copies, so a Go `sync.Mutex` protects only one copy. Anything that must hold across copies, like the last seat in a course, uses a database row lock (`SELECT ... FOR UPDATE`) or Redis. `core/course/services/enrollment/enrollment_integration_test.go` contains the concurrency test that proves the seat limit holds; it is the best single file for seeing how this project tests.

## 6. Making a change

**Run one program natively.** Containers need a rebuild after each code change. For faster work, stop the container you are changing and run the program from your terminal:

```bash
docker compose stop course-api
make run-course-api
```

`make run-<program>` takes its settings from your shell and `.env`. A program that talks to Postgres needs the DSN of its own service role and `POSTGRES_SEARCH_PATH=<schema>,public`; both are listed in `env.example`. `make build` builds every program into `bin/`.

**Add a database migration.** `make migrate-create service=course name=add_something` creates an empty numbered pair of up and down files in `migrations/course/`. Write both directions, then run `make migrate-up`. `make migrate-down service=course` undoes the latest one.

**Use a library from a module that does not use it yet.** Each module has its own `go.mod`. Add a `require` and a `replace` line for the library (and for anything that library depends on), then run `GOWORK=off go mod tidy` in the module. The `go.work` file only helps on your laptop; CI and Docker build with `GOWORK=off`, so a missing `replace` works locally and fails there.

**Rules the build checks for you.** A service may not require another service; a program may not link code it does not need (for example, `analytics-api` has no Temporal in it); inside the `course` service, a lint rule (`depguard` in `.golangci.yml`) keeps packages apart. If one of these fails, restructure the dependency; do not loosen the rule. The usual fix is a narrow interface in the package that needs the other.

**Working agreements.**

- A non-trivial design decision gets an ADR in `docs/adr/`. Thirty seconds recording the options you rejected saves the next person from guessing whether it was an accident.
- A schema change is a migration with a working down path.
- Code that touches shared state gets a concurrency test, and code that touches the database gets an integration test.
- If you add something the original brief did not ask for, or read an ambiguous requirement your own way, record it in `docs/rfc/differences-from-requirements.md`.

## 7. If something goes wrong

| Symptom | What to do |
|---|---|
| A port is already in use | Find the program with `lsof -nP -iTCP:<port> -sTCP:LISTEN`, stop it, or change the port in `docker-compose.yml` and `env.example` together |
| `make seed` waits a long time | The register endpoint allows 5 requests a minute per address and the seed waits and retries. The first run can take a few minutes |
| A program exits at start-up naming a variable | A required setting is missing; check `.env` against `env.example` |
| Confirming a signup, enrolling or publishing answers 503, or the status read stays pending | Temporal is not reachable: every write that publishes an event is a Temporal workflow (it is in the `core` profile). Check `docker compose ps temporal` and that `orchestrator-worker` (which runs the workflows) reports `temporal` ready on its internal `/health/ready` (port 9117); the Temporal UI (`make dev-workflow`) shows stuck workflows |
| An integration test fails with `context deadline exceeded` or `mapped port` | Docker was slow to start a container; run that test alone |

## 8. What to read next

1. `docs/rfc/smartcourse-rfc.md`, sections 3 and 4: the consistency model and the architecture overview that the rest derives from.
2. `core/course/services/enrollment/` (with its `repository/` and `handlers/v1/` counterparts): a small subject that shows a transaction (`StepEnroll`, the step `course-api`'s internal API serves) and, with `libs/contracts/courseflow` and `core/orchestrator/workflows/course`, the workflow around it and the synchronous-to-asynchronous boundary (`Enroll` starts the workflow and waits for it).
3. `migrations/`: the schema is the domain model.
4. `libs/README.md`: the conventions every module builds on.
5. `docs/guides/testing.md`: before your first test.
6. `docs/adr/smartcourse-adr.md`: why things are the way they are; read the records for the area you are about to touch.
7. `docs/prd/smartcourse-prd.md`: what the platform is for and what it must do.
