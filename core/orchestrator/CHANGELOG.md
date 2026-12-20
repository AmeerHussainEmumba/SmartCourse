# Changelog — core/orchestrator

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- Pre-merge review fix (2026-12-20): `BootstrapAdminWorkflow` hands off the activation's event when `ChangeRole` fails for good after the activation committed (before, the event was lost: the handoff came only after both steps). Deploying: the failure path now issues a child-workflow command it did not before; nothing is deployed, so no `GetVersion` gate, but drain open bootstrap workflows before rolling it out. The internal API tokens now bind the flow identity and actor headers (`libs/internalapi`), so the orchestrator and the services must be deployed together.

- Schema redesign PR 4 review fix (2026-12-20): a committed Promote's `course_published` is always handed off. `PublishCourseWorkflow` no longer relies on an execution timeout (course-api starts it without one; a timeout could close the run between the commit and the hand-off, leaving a live course with no event and nothing to recover it, since the release job only sees drafts). Refusing Promote near the timeout was rejected: a commit whose answer is lost is retried past any margin. The bound is now a deadline the workflow checks before Promote begins (`publishflow.Input.PromoteBy`, the claim plus `publishflow.Timeout`; the run's start plus `Timeout` when unset): a run past it is released with "the publish did not finish in time". A cancel that arrives while VerifyAssets and BuildOutline complete anyway is now caught before Promote too (released as cancelled). The workflow's commands changed: drain publish runs before deploying (no GetVersion gate; nothing is deployed). Tests in Temporal's test environment: Promote committing after the deadline is handed off, the deadline before Promote, cancel during the pair, cancel during Promote.

- Schema redesign PR 2 review fix (2026-12-18): when `BootstrapAdminWorkflow`'s make-admin step fails after the activation committed (refused because an active admin exists, or the workflow is cancelled), user_activated is still handed off, on a disconnected context, before the workflow returns the error.

- Schema redesign PR 1 review fix (2026-12-18): `BootstrapAdminWorkflow` runs its two steps with `eventflow.RunStep` and hands both events to one detached publish (`eventflow.HandOffOutcomes`), so user_activated always reaches Kafka before user_role_changed; every `Change` flow already gets one publish per outcome, in order.

- **Breaking (schema redesign PR 4):** the publish flow is rebuilt: steps Start, Validate, VerifyAssets beside BuildOutline, Promote (deciding, re-checks the instructor) and Release (step and reason recorded on the draft, `publish_failed` handed off); `ReleaseStalePublishWorkflow` becomes `ReleasePublishWorkflow`; the old metadata, index-search, warm-cache, mark-failed and cleanup steps and their replay tests are gone (no run of the old workflow survives the data wipe).

- Phase O3 (ADR-0039): the identity flows (ActivateUser, ChangeRole, UpdateProfile, BootstrapAdmin workflows) run here, on a fourth worker on `TEMPORAL_IDENTITY_TASK_QUEUE`; `activities.Identity` are HTTP clients of `identity-api`'s internal API (`INTERNAL_API_IDENTITY_URL`, now required). The orchestrator is the only process that hosts a Temporal worker and publishes events. The event-parking tests (unit and the poison-event integration test) moved here from `identity-worker`.

- Phase O2 (ADR-0039): the course flows (enroll, withdraw, complete lesson, archive, issue certificate) run here: `activities.Course` (HTTP clients of `course-api`'s internal routes) and a third worker on `TEMPORAL_COURSE_TASK_QUEUE` that registers `courseflow.Register` and `PublishEventWorkflow`. `orchestrator-worker` is now the only publisher of course events.

- New module (ADR-0039, phase O1): `orchestrator-worker` hosts the publish flow's workflows and its steps as HTTP clients of course-api's internal API, and the Kafka publish activity on a queue and worker pool of its own. No database access, enforced by `scripts/check-link-graph.sh`, `graph_test.go` and a guard self-test.
