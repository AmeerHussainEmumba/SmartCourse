# Changelog — libs/eventflow

## [Unreleased]

- `RetryStarter` and `TemporalRunner.StartRetrying` (and `eventflowtest.Inline.StartRetrying`): start a flow without waiting, bounded by `StartTimeout`, restarting an id whose earlier run closed without completing (`ALLOW_DUPLICATE_FAILED_ONLY`) and attaching to one still running (ADR-0038).

- Fix: `TemporalRunner.Run` no longer waits without a bound for the workflow's answer. `ResultTimeout` (default `DefaultResultTimeout`, 20 s, below the API's 30 s write timeout) ends the wait with a 503; the workflow is not cancelled and keeps running. With no worker polling, a request used to hang until the client gave up.
- Fix: `Run` starts with `WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE`; an id whose run already finished (the first answer was lost, or the wait timed out and the workflow completed afterwards) returns that run's result, the original success or rejection, instead of starting a second run that answered "already enrolled" for the request that had just enrolled. A finished id replays for the namespace's retention period.

- Module created (ADR-0037): `EventInput`, `EventID`, the `PublishEvent` activity, `HandOff`, `Publish`, `PublishEventWorkflow`, `PublishRetry`, `Register`.
