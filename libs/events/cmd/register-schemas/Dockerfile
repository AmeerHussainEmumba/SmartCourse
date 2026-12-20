# schema-init: a one-shot image that registers every event subject with the
# Schema Registry (libs/events/cmd/register-schemas: BACKWARD compatibility,
# idempotent). Compose runs it as `schema-init` before any worker starts;
# `make register-schemas` does the same from the host. It is not a service:
# it runs, prints one line per subject and exits.
# libs/events has no sibling-module dependencies, so it is the only module
# copied in. GOWORK=off means a new dependency fails this build instead of being
# papered over by go.work (scripts/check-dockerfile-modules.sh checks the list).
# Build context is the repo root: docker build -f libs/events/cmd/register-schemas/Dockerfile .
FROM golang:1.26.12-alpine AS build
ENV GOWORK=off CGO_ENABLED=0
WORKDIR /src
COPY libs/events ./libs/events
WORKDIR /src/libs/events
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/register-schemas ./cmd/register-schemas

# Alpine 3.25 (supported to 2028-11-01, alpinelinux.org/releases), pinned by
# the multi-arch index digest of 3.25.1: a re-pushed tag cannot change the image.
FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
# Run as an unprivileged user: a compromise of the tool should not be root in the container.
# apk upgrade: take the base image's security fixes released since its tag (Trivy in CI).
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates && adduser -D -H -u 10001 app
USER app
COPY --from=build /out/register-schemas /usr/local/bin/register-schemas
# SCHEMA_REGISTRY_URL is read by the tool (flag -registry overrides it).
ENTRYPOINT ["/usr/local/bin/register-schemas"]
