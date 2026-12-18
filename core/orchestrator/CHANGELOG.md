# Changelog — core/orchestrator

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- Schema redesign PR 2 review fix (2026-12-18): when `BootstrapAdminWorkflow`'s make-admin step fails after the activation committed (refused because an active admin exists, or the workflow is cancelled), user_activated is still handed off, on a disconnected context, before the workflow returns the error.

- Schema redesign PR 1 review fix (2026-12-18): `BootstrapAdminWorkflow` runs its two steps with `eventflow.RunStep` and hands both events to one detached publish (`eventflow.HandOffOutcomes`), so user_activated always reaches Kafka before user_role_changed; every `Change` flow already gets one publish per outcome, in order.

- `orchestrator-worker`: every Temporal worker has `WorkerStopTimeout` 20 s and the four stop in parallel (`stopAll`), so running activities drain within the 25 s shutdown; compose gives the container `stop_grace_period: 30s`.

- `StatsCheckWorkflow` and its schedule (07:00 and 19:00 Asia/Karachi, overlap skip) on the course queue, with steps on the analytics, course, identity and notification internal APIs; clients for `analytics` and `notification` (`INTERNAL_API_ANALYTICS_*`, `INTERNAL_API_NOTIFICATION_*`) (schema redesign PR 9b). Analytics' user counts are compared on every run; only the user_directory and recipients compare is limited to the 07:00 run (`copies_checked` in the result).

- `ChangeRoleWorkflow` starts the detached `RoleChangeCourseStepsWorkflow` for a user suspended or deleted (withdrawals, then system archives of an instructor's live courses on the course queue); the identity worker registers the two course steps (schema redesign PR 7). Review fix (2026-12-18): later role changes reach a running course side as a signal ordered by the user's event seq instead of a cancel (reactivation) or being dropped (a suspension finding the run already started), so suspend, reactivate, suspend always gets a course side for the last suspension and suspend then delete withdraws the rest as user_deleted.

- `ArchiveCourseWorkflow`, `DeleteCourseWorkflow` (phases, batches, continue-as-new, events published in the workflow) and `UnarchiveCourseWorkflow` on the course queue (schema redesign PR 6).

- **Breaking (schema redesign PR 5):** the course flows are enroll, withdraw, complete course (two events) and the recheck after a publish (batches, continue-as-new, a child of the publish workflow, registered on both workers); complete lesson, archive and issue certificate are gone (lessons are direct, certificates come with completion, archive returns in PR 6). The recheck runs another pass, with backoff, while a pass reports students waiting for their name; each run of it is bounded to 24 h. Review fix (2026-12-18): each batch's events go to one detached publish (`eventflow.HandOffAll`, in the step's order) instead of being published inline, so a Kafka outage longer than the 24 h run timeout no longer leaves committed completions without their events; and the passes stop after `courseflow.RecheckMaxPasses` (48, about 41 h, always spanning a 07:00 user_directory repair) with an error log naming the course and the waiting count and a failed run (`RecheckGaveUp`).

- **Breaking (schema redesign PR 4):** the publish flow is rebuilt: steps Start, Validate, VerifyAssets beside BuildOutline, Promote (deciding, re-checks the instructor) and Release (step and reason recorded on the draft, `publish_failed` handed off); `ReleaseStalePublishWorkflow` becomes `ReleasePublishWorkflow`; the old metadata, index-search, warm-cache, mark-failed and cleanup steps and their replay tests are gone (no run of the old workflow survives the data wipe).

- Phase O3 (ADR-0039): the identity flows (ActivateUser, ChangeRole, UpdateProfile, BootstrapAdmin workflows) run here, on a fourth worker on `TEMPORAL_IDENTITY_TASK_QUEUE`; `activities.Identity` are HTTP clients of `identity-api`'s internal API (`INTERNAL_API_IDENTITY_URL`, now required). The orchestrator is the only process that hosts a Temporal worker and publishes events. The event-parking tests (unit and the poison-event integration test) moved here from `identity-worker`.

- Phase O2 (ADR-0039): the course flows (enroll, withdraw, complete lesson, archive, issue certificate) run here: `activities.Course` (HTTP clients of `course-api`'s internal routes) and a third worker on `TEMPORAL_COURSE_TASK_QUEUE` that registers `courseflow.Register` and `PublishEventWorkflow`. `orchestrator-worker` is now the only publisher of course events.

- New module (ADR-0039, phase O1): `orchestrator-worker` hosts the publish flow's workflows and its steps as HTTP clients of course-api's internal API, and the Kafka publish activity on a queue and worker pool of its own. No database access, enforced by `scripts/check-link-graph.sh`, `graph_test.go` and a guard self-test.
