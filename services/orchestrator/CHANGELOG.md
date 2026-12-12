# Changelog — services/orchestrator

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- New module (ADR-0039, phase O1): `orchestrator-worker` hosts the publish flow's workflows and its steps as HTTP clients of course-api's internal API, and the Kafka publish activity on a queue and worker pool of its own. No database access, enforced by `scripts/check-link-graph.sh`, `graph_test.go` and a guard self-test.
