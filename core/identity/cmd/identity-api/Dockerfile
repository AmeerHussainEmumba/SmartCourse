# The identity-api image (ADR-0023; docs/plans/microservices-split.md §6). One
# image per binary: identity-worker has core/identity/cmd/identity-worker/Dockerfile. This image
# also carries the identity-admin CLI (first-admin bootstrap), so it can run
# beside the API: docker compose run --rm identity-api identity-admin
# (IDENTITY_ADMIN_EMAIL / IDENTITY_ADMIN_PASSWORD, optional IDENTITY_ADMIN_NAME).
#
# core/identity is one Go module for all three binaries, so the COPY list is
# the module's go.mod replace set (the same in both identity images; what each
# binary actually links is budgeted by scripts/check-link-graph.sh: identity-api
# must not link Kafka, Asynq, Temporal or Mongo). Keep it in step with go.mod:
# GOWORK=off below means a missing module fails this build instead of being
# papered over by go.work. scripts/check-dockerfile-modules.sh checks it.
# Build context is the repo root: docker build -f core/identity/cmd/identity-api/Dockerfile .
FROM golang:1.26.12-alpine AS build
ENV GOWORK=off CGO_ENABLED=0
WORKDIR /src
COPY libs/asynqx ./libs/asynqx
COPY libs/auth ./libs/auth
COPY libs/cache ./libs/cache
COPY libs/config ./libs/config
COPY libs/contracts ./libs/contracts
COPY libs/db ./libs/db
COPY libs/errors ./libs/errors
COPY libs/events ./libs/events
COPY libs/eventflow ./libs/eventflow
COPY libs/httpx ./libs/httpx
COPY libs/idempotency ./libs/idempotency
COPY libs/infra ./libs/infra
COPY libs/internalapi ./libs/internalapi
COPY libs/jobs ./libs/jobs
COPY libs/logging ./libs/logging
COPY libs/mongostore ./libs/mongostore
COPY libs/ratelimit ./libs/ratelimit
COPY libs/eventing ./libs/eventing
COPY libs/router ./libs/router
COPY libs/runtime ./libs/runtime
COPY libs/smtp ./libs/smtp
COPY libs/telemetry ./libs/telemetry
COPY libs/temporal ./libs/temporal
COPY libs/testenv ./libs/testenv
COPY core/identity ./core/identity
WORKDIR /src/core/identity
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/identity-api ./cmd/identity-api && \
    go build -trimpath -o /out/identity-admin ./cmd/identity-admin

# Alpine 3.25 (supported to 2028-11-01, alpinelinux.org/releases), pinned by
# the multi-arch index digest of 3.25.1: a re-pushed tag cannot change the image.
FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
# Run as an unprivileged user: a compromise of the service should not be root in the container.
# apk upgrade: take the base image's security fixes released since its tag (Trivy in CI).
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates && adduser -D -H -u 10001 app
USER app
COPY --from=build /out/identity-api /usr/local/bin/identity-api
COPY --from=build /out/identity-admin /usr/local/bin/identity-admin
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/identity-api"]
