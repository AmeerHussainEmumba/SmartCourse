# audit-worker (docs/plans/microservices-split.md §2, §6): the audit-archiver,
# the one consumer of every event topic. Writes the MongoDB archive and
# audit_log and parks its own failures in failed_events. No HTTP API; /metrics
# and the probes are on the internal listener (METRICS_HTTP_ADDR).
# Each service is its own Go module, so this image is built from that module
# plus only the library modules it depends on; nothing else in the repo is
# copied in. Keep the COPY list in step with the module's go.mod `replace`
# directives (scripts/check-dockerfile-modules.sh): GOWORK=off below means a
# missing module fails this build instead of being papered over by go.work.
# The image shares the module with core/audit/cmd/audit-api/Dockerfile.
# Build context is the repo root: docker build -f core/audit/cmd/audit-worker/Dockerfile .
FROM golang:1.26.12-alpine AS build
ENV GOWORK=off CGO_ENABLED=0
WORKDIR /src
COPY libs/auth ./libs/auth
COPY libs/cache ./libs/cache
COPY libs/config ./libs/config
COPY libs/contracts ./libs/contracts
COPY libs/db ./libs/db
COPY libs/errors ./libs/errors
COPY libs/eventbus ./libs/eventbus
COPY libs/eventflow ./libs/eventflow
COPY libs/events ./libs/events
COPY libs/httpx ./libs/httpx
COPY libs/infra ./libs/infra
COPY libs/kafka ./libs/kafka
COPY libs/logging ./libs/logging
COPY libs/mongostore ./libs/mongostore
COPY libs/eventing ./libs/eventing
COPY libs/router ./libs/router
COPY libs/runtime ./libs/runtime
COPY libs/telemetry ./libs/telemetry
COPY libs/temporal ./libs/temporal
COPY libs/testenv ./libs/testenv
COPY core/audit ./core/audit
WORKDIR /src/core/audit
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/audit-worker ./cmd/audit-worker

# Alpine 3.25 (supported to 2028-11-01, alpinelinux.org/releases), pinned by
# the multi-arch index digest of 3.25.1: a re-pushed tag cannot change the image.
FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
# Run as an unprivileged user: a compromise of the service should not be root in the container.
# apk upgrade: take the base image's security fixes released since its tag (Trivy in CI).
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates && adduser -D -H -u 10001 app
USER app
COPY --from=build /out/audit-worker /usr/local/bin/audit-worker
ENTRYPOINT ["/usr/local/bin/audit-worker"]
