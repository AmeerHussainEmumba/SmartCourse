# The notification service's worker (docs/plans/microservices-split.md §6): the
# Kafka consumers, the Asynq pools, the pending-delivery sweeper and the SMTP
# provider. One binary, no HTTP API; its internal listener (/metrics, /health/*)
# is METRICS_HTTP_ADDR (default :9100), published as 9114 on the host.
# The service is its own Go module, so this image is built from that module plus
# only the library modules it depends on; nothing else in the repo is copied in.
# Keep the COPY list in step with the module's go.mod `replace` directives —
# GOWORK=off below means a missing module fails this build instead of being
# papered over by go.work.
# Build context is the repo root: docker build -f core/notification/cmd/notification-worker/Dockerfile .
FROM golang:1.26.12-alpine AS build
ENV GOWORK=off CGO_ENABLED=0
WORKDIR /src
COPY libs/asynqx ./libs/asynqx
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
COPY libs/smtp ./libs/smtp
COPY libs/telemetry ./libs/telemetry
COPY libs/testenv ./libs/testenv
COPY core/notification ./core/notification
WORKDIR /src/core/notification
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/notification-worker ./cmd/notification-worker

# Alpine 3.25 (supported to 2028-11-01, alpinelinux.org/releases), pinned by
# the multi-arch index digest of 3.25.1: a re-pushed tag cannot change the image.
FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
# Run as an unprivileged user: a compromise of the service should not be root in the container.
# apk upgrade: take the base image's security fixes released since its tag (Trivy in CI).
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates && adduser -D -H -u 10001 app
USER app
COPY --from=build /out/notification-worker /usr/local/bin/notification-worker
EXPOSE 9100
ENTRYPOINT ["/usr/local/bin/notification-worker"]
