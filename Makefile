SHELL := /bin/bash
# Pinned to the version every module's go.mod (libs/testenv directly) already
# resolves, so CI, `make migrate-up` and the integration tests apply migrations
# with the same tool. Bump together with libs/testenv's go.mod.
MIGRATE_VERSION := v4.20.1
MIGRATE := go run -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate@$(MIGRATE_VERSION)

# Load .env into every recipe's environment, if it exists — plain Go has no
# built-in dotenv support (that's a Node/Python convention, not a Go or Make
# one), so without this, `go run` here would see none of it. `include`
# parses KEY=value lines as Make variables; `export` re-exports every
# variable Make knows (not just ones from this file) to child processes,
# which is what makes `go run ./core/identity/cmd/identity-api` (or the other core/*/cmd/*)
# actually see them.
ifneq (,$(wildcard .env))
    include .env
    export
endif

DSN ?= $(POSTGRES_DSN)

# Schema-per-service (ADR-0024): five independent migration sets, one per
# Postgres schema, each tracked by its own x-migrations-table so they don't
# collide on a single shared schema_migrations row. Order matters only for
# `up`/`migrate-down-all` — platform first (citext/pg_trgm live in `public`,
# needed before the service tables that use them) — not for
# individual-service migrate-down, where cross-schema ordering doesn't apply
# (ADR-0024: no cross-schema FKs).
MIGRATION_SERVICES := platform identity course analytics notification
MIGRATION_SERVICES_REVERSED := notification analytics course identity platform

.PHONY: loadtest-up loadtest loadtest-down dev-core dev-workflow dev-events dev-observability dev-full dev-down stack-up register-schemas \
        migrate-up migrate-down migrate-down-all migrate-create db-roles \
        build run \
        lint check-link-graph check-module-graph check-orchestrator-only check-dockerfile-modules check-module-hygiene check-dev-defaults check-http-hardening check-required-env check-pending-e2e check-e2e-map test-ci-select test-guards verify-deliverables test test-race test-integration test-e2e test-e2e-cover test-e2e-adversarial coverage seed fmt

## --- Local environment (ADR-0018, docs/guides/local-stack.md) -----------
#
# Profiles are cumulative:
#   dev-core           Postgres, Redis, MinIO, Mailpit, Kafka, Schema Registry,
#                      MongoDB, Temporal, Swagger UI and all ten long-running binaries
#                      (Temporal is in core: every write that publishes an event
#                      is a workflow, ADR-0037).
#   dev-workflow       core + Temporal UI.
#   dev-observability  workflow + Prometheus, Grafana, Jaeger, Kafka UI,
#                     pgAdmin, Redis Commander, Mongo Express.
#   dev-full           everything.
# `up -d` builds only images that do not exist yet; after a code change run
# `make dev-core UP_FLAGS=--build` (or `docker compose --profile core build`).
# Migrations are an explicit step (RFC 5.8): `make migrate-up`, or `make stack-up`
# for the whole first-run sequence.
UP_FLAGS ?=

dev-core:
	docker compose --profile core up -d $(UP_FLAGS)

dev-workflow:
	docker compose --profile workflow up -d $(UP_FLAGS)

# Deprecated alias, kept so old muscle memory and docs still work: Kafka, the
# Schema Registry and MongoDB moved into `core` when the services were split
# (docs/plans/microservices-split.md section 6), so there is no separate
# `events` profile any more.
dev-events: dev-core
	@echo "dev-events is an alias of dev-core: Kafka, Schema Registry and MongoDB are in the core profile now."

dev-observability:
	docker compose --profile observability up -d $(UP_FLAGS)

dev-full:
	docker compose --profile full up -d $(UP_FLAGS)

# Stops every profile's containers; volumes (data) are kept. `docker compose
# down -v` would delete them.
dev-down:
	docker compose --profile full down

# Registers every event subject with the Schema Registry (BACKWARD
# compatibility, idempotent): the host-side twin of compose's `schema-init`.
# Needs the registry up (`make dev-core`); SCHEMA_REGISTRY_URL from .env,
# default http://localhost:8081.
register-schemas:
	cd libs/events && go run ./cmd/register-schemas -registry "$(or $(SCHEMA_REGISTRY_URL),http://localhost:8081)"

# Optional first-run convenience on a FRESH stack: starts the infrastructure,
# applies the migrations and the per-service roles, registers the schemas, starts
# every service of STACK_PROFILE (default workflow: all ten long-running binaries), then
# creates the first admin when IDENTITY_ADMIN_EMAIL and IDENTITY_ADMIN_PASSWORD
# are set (env or .env). It runs against the compose project's published ports
# with the dev DSN unless .env overrides POSTGRES_DSN. Safe to repeat: migrations,
# roles, schemas and the admin are all idempotent.
#   IDENTITY_ADMIN_EMAIL=admin@smartcourse.local IDENTITY_ADMIN_PASSWORD='...' make stack-up
STACK_PROFILE ?= workflow
STACK_DSN ?= $(or $(POSTGRES_DSN),postgres://smartcourse:smartcourse@localhost:5433/smartcourse?sslmode=disable)

stack-up:
	docker compose --profile $(STACK_PROFILE) up -d --wait postgres schema-registry
	@$(MAKE) --no-print-directory migrate-up DSN='$(STACK_DSN)' \
		SVC_IDENTITY_PASSWORD='$(or $(SVC_IDENTITY_PASSWORD),svc_identity_dev)' \
		SVC_COURSE_PASSWORD='$(or $(SVC_COURSE_PASSWORD),svc_course_dev)' \
		SVC_ANALYTICS_PASSWORD='$(or $(SVC_ANALYTICS_PASSWORD),svc_analytics_dev)' \
		SVC_NOTIFICATION_PASSWORD='$(or $(SVC_NOTIFICATION_PASSWORD),svc_notification_dev)'
	@$(MAKE) --no-print-directory register-schemas
	docker compose --profile $(STACK_PROFILE) up -d --wait $(UP_FLAGS)
	@if [ -n "$(IDENTITY_ADMIN_EMAIL)" ] && [ -n "$(IDENTITY_ADMIN_PASSWORD)" ]; then \
		docker compose --profile $(STACK_PROFILE) run --rm --no-deps --entrypoint identity-admin \
			-e IDENTITY_ADMIN_EMAIL -e IDENTITY_ADMIN_PASSWORD -e IDENTITY_ADMIN_NAME identity-api; \
	else \
		echo "stack-up: IDENTITY_ADMIN_EMAIL / IDENTITY_ADMIN_PASSWORD not set: no admin created (see env.example, First admin)"; \
	fi

## --- Migrations (migrations/README.md) -----------------------------------

migrate-up:
	@for svc in $(MIGRATION_SERVICES); do \
		echo "--- $$svc ---"; \
		$(MIGRATE) -path migrations/$$svc -database "$(DSN)&x-migrations-table=$${svc}_schema_migrations" up || exit 1; \
	done
	@$(MAKE) --no-print-directory db-roles

# Creates/re-converges the per-service Postgres roles and their grants
# (scripts/db-roles.sh; passwords come from SVC_*_PASSWORD in .env, see
# env.example). Runs as the migration owner ($(DSN)); safe to repeat.
db-roles:
	@DB_OWNER_DSN="$(DSN)" ./scripts/db-roles.sh

# Rolls back one migration for a single service: `make migrate-down service=course`.
migrate-down:
	@if [ -z "$(service)" ]; then echo "usage: make migrate-down service=<$(MIGRATION_SERVICES)>"; exit 1; fi
	$(MIGRATE) -path migrations/$(service) -database "$(DSN)&x-migrations-table=$(service)_schema_migrations" down 1

# Full teardown of every service's schema, reverse of migrate-up's order —
# a local dev reset, not something CI or production ever calls. It drops the
# citext type, so restart the app containers before the next `make migrate-up
# && make seed` (their pooled connections fail with "cache lookup failed for type").
migrate-down-all:
	@for svc in $(MIGRATION_SERVICES_REVERSED); do \
		echo "--- $$svc ---"; \
		$(MIGRATE) -path migrations/$$svc -database "$(DSN)&x-migrations-table=$${svc}_schema_migrations" down -all || exit 1; \
	done

# `make migrate-create service=course name=add_something`
migrate-create:
	@if [ -z "$(service)" ]; then echo "usage: make migrate-create service=<$(MIGRATION_SERVICES)> name=<name>"; exit 1; fi
	$(MIGRATE) create -ext sql -dir migrations/$(service) -seq $(name)

## --- Running the binaries (ADR-0022 + ADR-0023: ten binaries, five services) -----------
#
# Two ways to run the app:
#   - Natively (fastest iteration): `make dev-core` for infra only, then
#     these targets in separate terminals. Each run-*-api target defaults
#     HTTP_PORT to a distinct port (matching docker-compose.yml's host
#     port mapping for the same service) so all three can run at once
#     without fighting over 8080 — override with `HTTP_PORT=... make
#     run-course-api` if you need something else.
#   - Fully containerized: `make dev-core` on its own now also builds and
#     starts the service containers (every binary in docs/plans/microservices-split.md),
#     since they're in the `core` profile too (docker-compose.yml) —
#     migrations still need `make migrate-up` as a separate, explicit
#     step either way (RFC §5.8 — no auto-migration on container start).

# run-<binary> and build-<binary> are generic pattern rules at the end of this file.

## --- Quality gates (CI runs the same targets — see .github/workflows/ci.yml)

fmt:
	gofmt -l .

lint:
	scripts/for-each-module.sh golangci-lint run ./...

# Fails if a service binary links a module or the Temporal SDK it shouldn't
# (docs/plans/module-split.md).
check-link-graph:
	scripts/check-link-graph.sh

# Fails if a Go module requires a sibling module it may not (a service importing
# another service, a library importing a service) — scripts/check-module-graph.sh.
check-module-graph:
	scripts/check-module-graph.sh

# Only the orchestrator hosts a Temporal worker or builds the Kafka event producer
# (ADR-0039) — scripts/check-orchestrator-only.sh.
check-orchestrator-only:
	scripts/check-orchestrator-only.sh

# Each Dockerfile's COPY list must equal its module's replace and require
# closure; a mismatch breaks the image build or couples it to extra modules.
check-dockerfile-modules:
	scripts/check-dockerfile-modules.sh

# go.work vs go.mod files, replace targets exist, go mod tidy is a no-op, and
# no third-party version skew across modules.
check-module-hygiene:
	scripts/check-module-hygiene.sh

# Static policy scans: placeholder signing keys and the seed guard, containers
# that run as root, published compose ports; server timeouts, body cap and
# trusted-proxy policy.
check-dev-defaults:
	scripts/check-dev-defaults.sh

check-http-hardening:
	scripts/check-http-hardening.sh

# Builds each of the ten binaries and starts it once per required variable
# with that variable unset: it must exit non-zero, name the variable, and start
# no server. No Docker or running service needed.
check-required-env:
	scripts/check-required-env.sh

# Fails when an end-to-end spec (E1 to E14, test/e2e) is still a skipped
# placeholder past the phase that owns it: scripts/check-pending-e2e.sh.
check-pending-e2e:
	scripts/check-pending-e2e.sh

# Every e2e-tagged Test function has an entry in test/e2e/scenario-map.json
# (scenario -> services) and the map names no missing test.
check-e2e-map:
	scripts/check-e2e-map.sh

# Unit tests of the CI selection logic (scripts/ci-select.sh, ci-e2e-gate.sh).
test-ci-select:
	scripts/test-ci-select.sh

# Mutation test of the guards themselves: injects violations into a copy of
# the tree and checks the right guard fails (slow; copies the repo).
test-guards:
	scripts/test-guards.sh

# Live checks against a running stack (docs/plans/week-3-acceptance-matrix.md);
# rows for features not built yet print PENDING and do not fail the run.
verify-deliverables:
	scripts/verify-deliverables.sh

test:
	scripts/for-each-module.sh go test ./...

test-race:
	scripts/for-each-module.sh go test -race ./...

test-integration:
	scripts/for-each-module.sh go test -race -tags=integration ./...

# The container-tier end-to-end scenarios (test/e2e/harness, build tag `e2e`):
# a dozen containers and the real service binaries as subprocesses, so it needs
# Docker and several minutes and is not part of test-integration. One scenario:
# `make test-e2e E2E_RUN=TestE2E_E01`.
E2E_RUN ?= TestE2E_
test-e2e:
	cd test/e2e && GOWORK=off go test -tags=e2e -count=1 -timeout 40m -v -run '$(E2E_RUN)' ./...

# The same scenarios with the service binaries built for coverage
# (go build -cover -coverpkg=<the module's packages>, test/e2e/harness/cover.go):
# each binary writes its counters to E2E_COVERDIR when it exits on SIGTERM, and
# scripts/e2e-coverage-report.sh merges them into a per-module and per-package
# report (summary.txt, <module>.func.txt, <module>.html) under
# $(E2E_COVERDIR)/report. Only its counters/ and report/ subdirectories are
# removed first (never the directory itself or anything else in it), so the
# report is of this run only. E2E_COVERDIR must be an absolute path.
# docs/guides/testing.md "E2E coverage".
E2E_COVERDIR ?= $(CURDIR)/test/e2e/.cover
test-e2e-cover:
	@case '$(E2E_COVERDIR)' in \
	  /?*) ;; \
	  *) echo "test-e2e-cover: E2E_COVERDIR must be an absolute path other than / (got '$(E2E_COVERDIR)')" >&2; exit 1 ;; \
	esac
	for d in counters report; do \
	  if [ -e '$(E2E_COVERDIR)'/$$d ]; then rm -r '$(E2E_COVERDIR)'/$$d || exit 1; fi; \
	done; mkdir -p '$(E2E_COVERDIR)/counters'
	cd test/e2e && E2E_COVER=1 E2E_COVERDIR='$(E2E_COVERDIR)/counters' GOWORK=off go test -tags=e2e -count=1 -timeout 90m -v -run '$(E2E_RUN)' ./... ; \
	  status=$$?; cd '$(CURDIR)' && scripts/e2e-coverage-report.sh '$(E2E_COVERDIR)/counters' '$(E2E_COVERDIR)/report'; exit $$status

# Per-service statement coverage by tier: unit, unit+integration (needs
# Docker) and unit+integration+E2E, against the 90% target
# (scripts/service-coverage.sh). The E2E column merges the profile of the last
# `make test-e2e-cover` run ($(E2E_COVERDIR)/report/profile.txt).
# `make coverage COVER_TIERS=unit` runs only the unit tier (no Docker).
COVER_TIERS ?= unit integration
coverage:
	COVER_TIERS='$(COVER_TIERS)' E2E_PROFILE='$(E2E_COVERDIR)/report/profile.txt' scripts/service-coverage.sh

# The adversarial scenarios (certificate mirror stall, MongoDB outage, two
# replicas killed in turn) are slow and outage-shaped, so CI runs them on pushes
# to main only (docs/guides/ci.md), not on every PR.
test-e2e-adversarial:
	cd test/e2e && GOWORK=off go test -tags=e2e -count=1 -timeout 60m -v -run '^TestAdversarial_' ./...

# `make seed` has two steps (tools/seed/README.md). First the first admin is
# created inside the identity-api image with its identity-admin CLI
# (/usr/local/bin/identity-admin, core/identity/README.md); it is the one
# account the HTTP API cannot create, and it needs the stack's own database and
# Redis settings, which is why it runs through `docker compose run` against the
# identity-api service. Then tools/seed runs on the HOST as a plain HTTP client
# of the published ports (identity-api 8090, course-api 8091, analytics-api 8092):
# it touches no database, Redis, MinIO or Temporal itself. Override the admin
# with SEED_ADMIN_EMAIL / SEED_ADMIN_PASSWORD and the targets with IDENTITY_URL,
# COURSE_URL, ANALYTICS_URL (see env.example).
SEED_ADMIN_EMAIL ?= admin@smartcourse.local
SEED_ADMIN_PASSWORD ?= change-me-admin-password

# The recipe lines start with @ so make does not echo the admin password.
seed:
	@IDENTITY_ADMIN_EMAIL="$(SEED_ADMIN_EMAIL)" IDENTITY_ADMIN_PASSWORD="$(SEED_ADMIN_PASSWORD)" \
	  docker compose run --rm -T --no-deps --entrypoint identity-admin -e IDENTITY_ADMIN_EMAIL -e IDENTITY_ADMIN_PASSWORD identity-api
	@SEED_ADMIN_EMAIL="$(SEED_ADMIN_EMAIL)" SEED_ADMIN_PASSWORD="$(SEED_ADMIN_PASSWORD)" go run ./tools/seed

## --- Load test (tools/loadtest/README.md, docs/perf/README.md) -----------
# A separate compose project (scperf) with the load-test overlay, so it never
# touches the dev stack's volumes. `make loadtest-up` builds and starts it,
# migrates and creates the first admin; `make loadtest` runs the harness
# (LOADTEST_ARGS passes flags, e.g. LOADTEST_ARGS='-flows login -stage 20s');
# `make loadtest-down` removes the project and its volumes.
LOADTEST_COMPOSE := COMPOSE_PROJECT_NAME=scperf COMPOSE_FILE=docker-compose.yml:tools/loadtest/compose.perf.yml
LOADTEST_ARGS ?=

loadtest-up:
	@$(LOADTEST_COMPOSE) IDENTITY_ADMIN_EMAIL="$(SEED_ADMIN_EMAIL)" IDENTITY_ADMIN_PASSWORD="$(SEED_ADMIN_PASSWORD)" \
	  $(MAKE) --no-print-directory stack-up UP_FLAGS=--build

loadtest:
	@LOADTEST_ADMIN_EMAIL="$(SEED_ADMIN_EMAIL)" LOADTEST_ADMIN_PASSWORD="$(SEED_ADMIN_PASSWORD)" go run ./tools/loadtest $(LOADTEST_ARGS)

loadtest-down:
	$(LOADTEST_COMPOSE) docker compose --profile full down -v

## --- Binaries (docs/plans/microservices-split.md) -----------------------
# One module per service, one or two binaries each. BINARY is <service>/<binary>.
BINARIES := identity/identity-api identity/identity-worker identity/identity-admin \
            course/course-api course/course-worker \
            analytics/analytics-api analytics/analytics-worker \
            notification/notification-worker \
            audit/audit-api audit/audit-worker \
            orchestrator/orchestrator-worker

# `make build` builds every binary into bin/; `make build-course-api` builds one.
build:
	@for b in $(BINARIES); do go build -o bin/$${b##*/} ./core/$${b%%/*}/cmd/$${b##*/} || exit 1; done

build-%:
	@b=$$(for x in $(BINARIES); do case $$x in */$*) echo $$x;; esac; done); [ -n "$$b" ] || { echo "unknown binary $*"; exit 1; }; go build -o bin/$* ./core/$${b%%/*}/cmd/$*

# `make run-course-api` runs one binary natively (its environment comes from your shell or .env).
run-%:
	@b=$$(for x in $(BINARIES); do case $$x in */$*) echo $$x;; esac; done); [ -n "$$b" ] || { echo "unknown binary $*"; exit 1; }; go run ./core/$${b%%/*}/cmd/$*
