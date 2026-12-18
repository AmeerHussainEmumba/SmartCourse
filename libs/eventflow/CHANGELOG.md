# Changelog — libs/eventflow

## [Unreleased]

- `actor` subpackage: the actor context helpers without the Temporal SDK (`WithActor`/`ActorFrom` delegate to it), so the internal API client no longer needs eventflow's workflow side for them.

- `WithExecutionTimeout` (start option; `StartSettings.ExecutionTimeout`) and `Outcome.All()` (every event of an outcome, for workflows outside the package).

- Redesign review fixes (2026-12-18): `EventInput.Subject` and `step.Flow.EventAbout` for batch steps; `EventID` length-prefixes its parts. One detached publish per outcome, in order: `PublishEventWorkflow` now takes `Events` (the events of one outcome; a lone `EventInput`, the input of a run started earlier, still decodes) and publishes them one after another, each retried without limit before the next starts; `Change` hands all of an outcome's events to one such child (id `event-` + the first event's id) instead of one child per event, so course_completed and certificate_issued, or user_activated and user_role_changed, can no longer reach Kafka reversed. New: `HandOffAll`, `HandOffOutcomes`, `RunStep` (the database step without the publish); `HandOff(ev)` is `HandOffAll` of one event.

- Redesign (2026-12-17): `EventID` is UUIDv5(workflow id, step, event type, subject); `step.Flow` carries `Step`; `EventInput.WithID(workflowID, step)` uses the aggregate as the subject.

- ADR-0039 (O4): the database side of a step (`Flow`, `NewFlow`, `Run`, `NextSeq`, `NewEvent`) moved to the package `libs/eventflow/step` so the rest of the module links no gorm; `FlowOf` (built a flow from a Temporal activity context, no remaining user) is removed.

- `SetPublishActivityQueue`: the publish activity can run on a queue of its own (ADR-0039). One start-without-waiting API: `Starter.Start(..., opts...)` with `WithMemo` and `RetryFailedRuns`, `Flows` (Runner + Starter) and `ResolveStartOptions`; `Dispatcher`, `RetryStarter` and `StartRetrying` are gone.

- `Dispatcher` (a `Runner` with `Accept`) and `TemporalRunner.Accept`: start a flow without waiting for it (bounded by `StartTimeout`, 503 when Temporal is unreachable, memo stored with the run, an id that already ran is not an error). `TemporalRunner.Lookup` and `FlowStatus` (`FlowNotFound`, `FlowRunning`, `FlowCompleted`, `FlowRejected` with the refusal, `FlowFailed`) report how a started flow stands, for the status read of ADR-0038; `TemporalRunner.Converter` decodes the memo when the client has a payload codec. `IsRejection`. `eventflowtest.Inline` implements `Accept` by running the flow to completion in process.
- `RetryStarter` and `TemporalRunner.StartRetrying` (and `eventflowtest.Inline.StartRetrying`): start a flow without waiting, bounded by `StartTimeout`, restarting an id whose earlier run closed without completing (`ALLOW_DUPLICATE_FAILED_ONLY`) and attaching to one still running (ADR-0038).
- `RetryStarter` and `TemporalRunner.StartRetrying` (and `eventflowtest.Inline.StartRetrying`): start a flow without waiting, bounded by `StartTimeout`, restarting an id whose earlier run closed without completing (`ALLOW_DUPLICATE_FAILED_ONLY`) and attaching to one still running (ADR-0038).
- `Dispatcher` (a `Runner` with `Accept`) and `TemporalRunner.Accept`: start a flow without waiting for it (bounded by `StartTimeout`, 503 when Temporal is unreachable, memo stored with the run, an id that already ran is not an error). `TemporalRunner.Lookup` and `FlowStatus` (`FlowNotFound`, `FlowRunning`, `FlowCompleted`, `FlowRejected` with the refusal, `FlowFailed`) report how a started flow stands, for the status read of ADR-0038; `TemporalRunner.Converter` decodes the memo when the client has a payload codec. `IsRejection`. `eventflowtest.Inline` implements `Accept` by running the flow to completion in process.

- Fix: `TemporalRunner.Run` no longer waits without a bound for the workflow's answer. `ResultTimeout` (default `DefaultResultTimeout`, 20 s, below the API's 30 s write timeout) ends the wait with a 503; the workflow is not cancelled and keeps running. With no worker polling, a request used to hang until the client gave up.
- Fix: `Run` starts with `WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE`; an id whose run already finished (the first answer was lost, or the wait timed out and the workflow completed afterwards) returns that run's result, the original success or rejection, instead of starting a second run that answered "already enrolled" for the request that had just enrolled. A finished id replays for the namespace's retention period.

- Module created (ADR-0037): `EventInput`, `EventID`, the `PublishEvent` activity, `HandOff`, `Publish`, `PublishEventWorkflow`, `PublishRetry`, `Register`.
