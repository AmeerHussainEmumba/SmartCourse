# orchestrator-worker (ADR-0039): hosts the Temporal workflows and activities of the
# publish flow. It has NO database access: its activities call the steps a service
# exposes on its internal API, and it publishes the events they describe to Kafka.
# /metrics and the probes are on the internal listener (METRICS_HTTP_ADDR).
# Each service is its own Go module, so this image is built from that module
# plus only the library modules it depends on; nothing else in the repo is
# copied in. Keep the COPY list in step with the module's go.mod `replace`
# directives (scripts/check-dockerfile-modules.sh): GOWORK=off below means a
# missing module fails this build instead of being papered over by go.work.
# Some of those library modules hold database code (libs/db, libs/cache, the root
# of libs/infra) because libs/runtime requires libs/infra as a module; the binary
# links none of it (scripts/check-link-graph.sh enforces that, and a self-test in
# scripts/test-guards.sh proves the rule).
# Build context is the repo root: docker build -f core/orchestrator/cmd/orchestrator-worker/Dockerfile .
FROM golang:1.26.12-alpine AS build
ENV GOWORK=off CGO_ENABLED=0
WORKDIR /src
COPY libs/cache ./libs/cache
COPY libs/config ./libs/config
COPY libs/contracts ./libs/contracts
COPY libs/db ./libs/db
COPY libs/errors ./libs/errors
COPY libs/eventbus ./libs/eventbus
COPY libs/eventflow ./libs/eventflow
COPY libs/eventing ./libs/eventing
COPY libs/events ./libs/events
COPY libs/httpx ./libs/httpx
COPY libs/infra ./libs/infra
COPY libs/internalapi ./libs/internalapi
COPY libs/kafka ./libs/kafka
COPY libs/logging ./libs/logging
COPY libs/mongostore ./libs/mongostore
COPY libs/router ./libs/router
COPY libs/runtime ./libs/runtime
COPY libs/telemetry ./libs/telemetry
COPY libs/temporal ./libs/temporal
COPY libs/testenv ./libs/testenv
COPY core/orchestrator ./core/orchestrator
WORKDIR /src/core/orchestrator
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/orchestrator-worker ./cmd/orchestrator-worker

# Alpine 3.25 (supported to 2028-11-01, alpinelinux.org/releases), pinned by
# the multi-arch index digest of 3.25.1: a re-pushed tag cannot change the image.
FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
# Run as an unprivileged user: a compromise of the service should not be root in the container.
# apk upgrade: take the base image's security fixes released since its tag (Trivy in CI).
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates && adduser -D -H -u 10001 app
USER app
COPY --from=build /out/orchestrator-worker /usr/local/bin/orchestrator-worker
ENTRYPOINT ["/usr/local/bin/orchestrator-worker"]
