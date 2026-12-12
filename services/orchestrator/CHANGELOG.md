# Changelog — services/orchestrator

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- Phase O2 (ADR-0039): the course flows (enroll, withdraw, complete lesson, archive, issue certificate) run here: `activities.Course` (HTTP clients of `course-api`'s internal routes) and a third worker on `TEMPORAL_COURSE_TASK_QUEUE` that registers `courseflow.Register` and `PublishEventWorkflow`. `orchestrator-worker` is now the only publisher of course events.

- New module (ADR-0039, phase O1): `orchestrator-worker` hosts the publish flow's workflows and its steps as HTTP clients of course-api's internal API, and the Kafka publish activity on a queue and worker pool of its own. No database access, enforced by `scripts/check-link-graph.sh`, `graph_test.go` and a guard self-test.
