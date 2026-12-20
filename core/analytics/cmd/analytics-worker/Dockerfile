# The analytics-worker image (docs/plans/microservices-split.md): the analytics
# Kafka consumers, and the course tombstone prune job. No public
# port; /metrics and health on the internal listener :9100.
# Both analytics binaries build from the one core/analytics module, so both
# images copy the same module set: the COPY list must equal the module's go.mod
# `replace` directives (scripts/check-dockerfile-modules.sh). GOWORK=off below
# means a missing module fails this build instead of being papered over by
# go.work. What each binary actually links is budgeted per binary in
# scripts/check-link-graph.sh (analytics-api links no Kafka, Asynq or Temporal).
# Build context is the repo root: docker build -f core/analytics/cmd/analytics-worker/Dockerfile .
FROM golang:1.26.12-alpine AS build
ENV GOWORK=off CGO_ENABLED=0
WORKDIR /src
COPY libs/asynqx ./libs/asynqx
COPY libs/auth ./libs/auth
COPY libs/cache ./libs/cache
COPY libs/config ./libs/config
COPY libs/internalapi ./libs/internalapi
COPY libs/eventflow ./libs/eventflow
COPY libs/contracts ./libs/contracts
COPY libs/db ./libs/db
COPY libs/errors ./libs/errors
COPY libs/eventbus ./libs/eventbus
COPY libs/events ./libs/events
COPY libs/httpx ./libs/httpx
COPY libs/idempotency ./libs/idempotency
COPY libs/infra ./libs/infra
COPY libs/jobs ./libs/jobs
COPY libs/kafka ./libs/kafka
COPY libs/logging ./libs/logging
COPY libs/mongostore ./libs/mongostore
COPY libs/eventing ./libs/eventing
COPY libs/router ./libs/router
COPY libs/runtime ./libs/runtime
COPY libs/telemetry ./libs/telemetry
COPY libs/testenv ./libs/testenv
COPY core/analytics ./core/analytics
WORKDIR /src/core/analytics
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/analytics-worker ./cmd/analytics-worker

# Alpine 3.25 (supported to 2028-11-01, alpinelinux.org/releases), pinned by
# the multi-arch index digest of 3.25.1: a re-pushed tag cannot change the image.
FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
# Run as an unprivileged user: a compromise of the service should not be root in the container.
# apk upgrade: take the base image's security fixes released since its tag (Trivy in CI).
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates && adduser -D -H -u 10001 app
USER app
COPY --from=build /out/analytics-worker /usr/local/bin/analytics-worker
EXPOSE 9100
ENTRYPOINT ["/usr/local/bin/analytics-worker"]
