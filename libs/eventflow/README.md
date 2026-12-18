# libs/eventflow

How a state change becomes a Kafka event without an outbox (ADR-0037). The workflow that makes the change ends by publishing the event; Temporal's retries replace the relay.

```
handler ──start workflow by id──▶ Temporal            (TemporalRunner.Run, bounded to 5 s; 503 if unreachable)
                                    │  1. DB activity (orchestrator-worker): an HTTP call to the owning service's
                                    │     internal API, whose transaction runs inside step.Run and returns an
                                    │     Outcome (result + event[s]); its result is stored in flow_results
                                    │  2. HandOffAll: start ONE detached PublishEventWorkflow for the outcome
                                    │     (id = "event-" + first event id)
                                    ▼
                         PublishEvent activity per event, in order ──▶ Kafka   (no attempt limit, 1 s doubling to 30 s, 30 s per attempt)
```

The request answers when step 1 has committed; it never waits for Kafka. Flows nobody waits on (publish, archive and delete) still hand their events to the detached publish; `Publish` / `ChangeAsync` publish inside the calling workflow instead (the stats check's repair events).

## What is here

The database side of a step (`Flow`, `Run`, `NextSeq`, `NewEvent`) is the package `libs/eventflow/step`, the only part of this module that uses a database library; a service's internal API endpoint uses it. The rest of the module (workflows, publish, `Runner`, `Fail`/`Decode`) links no gorm, so `orchestrator-worker` can import it (ADR-0039).

- `EventInput`: one event (type, aggregate, payload as JSON, `OccurredAt`, `Seq`, actor). The database activity fills it in the transaction that made the change.
- `EventID(workflowID, step, eventType, subject)`: the deterministic UUIDv5 event id, so a retry, a replay, a run continued as new and a redelivery name the same event and the consumer's keyed write absorbs the duplicate. The subject (`EventInput.Subject`, or the aggregate when empty; `step.Flow.EventAbout` sets it) keeps apart the events of one step that touches many rows of one aggregate, such as 500 withdrawals of one course. The parts are length-prefixed. A workflow id must name one operation, never a long-lived thing like a user.
- `step.Flow` / `step.NewFlow()` (package `libs/eventflow/step`): the identity of one run of one activity (`Key` = workflow id, run id, activity id; `WorkflowID`; `Step`, the activity type). A service method takes a `Flow` instead of a Temporal context, so the service packages import no Temporal SDK. `Flow.Event` describes an event for the change in progress (marshals the payload, takes `Seq`, stamps the time, sets the event id) and falls back to the user who started the flow when no actor is given.
- `step.Run[T](ctx, db, flow, fn)`: runs `fn` in one transaction at most once per `Flow.Key`. The first run stores what `fn` returned in the service's `flow_results` table in the same transaction; a retry (lost acknowledgement, or a second attempt racing the first after a timeout, serialised by an advisory lock) returns the stored result without running `fn` again. An error from `fn` rolls back and stores nothing. `PruneResults` deletes rows older than a retention (`libs/jobs.PruneFlowResults`, default 168 h, longer than Temporal's retention).
- `step.NextSeq` / `step.NewEvent`: the ordering number from the schema's `event_seq` sequence, taken in the writing transaction.
- `Outcome` / `NewOutcome`: what a database activity returns: the service's result as JSON for the caller waiting on the workflow, and the event(s) to publish (`Event`, plus `Events` when one transaction produces several).
- `Change` / `ChangeAsync`: the whole body of a flow. `Change` runs the activity (`ChangeRetry`: 500 ms doubling to 10 s, no attempt limit, 15 s per attempt), hands all of its events, in order, to one detached publish and returns the activity's result; `ChangeAsync` publishes them, in order, inside the workflow. `RunStep` is the database step alone, for a workflow whose several steps must reach Kafka in step order: it hands their outcomes to `HandOffOutcomes` together (bootstrap admin).
- `Fail` / `Decode`: a rejection of the request (an `*AppError` below 500: "course full", "not found", a validation failure) crosses Temporal as a non-retryable `RequestRejected` ApplicationError carrying status, code and message, so the handler answers exactly as before; anything else is retried, and a failure that is not a rejection decodes to a 503.
- `Runner` / `TemporalRunner{Client, Queue, Actor}`: `Run` starts a flow by id (an id already running is attached to, so a retried request gets the first answer) and waits for its result, bounded to `StartTimeout` (5 s) to start and to `ResultTimeout` (`DefaultResultTimeout`, 20 s, below the 30 s HTTP write timeout) to wait, after which the caller gets a 503 and the workflow keeps running; an id that already finished returns that run's original result (success or rejection), so a retried Idempotency-Key never runs the change twice (how long a finished id replays is the Temporal namespace retention); `Start` (the `Starter` interface) starts a flow nobody waits on, idempotently, for a consumer that moves on.
- `Activities.PublishEvent`: encodes and produces through `libs/eventbus`'s publisher. A broker problem is retried; a permanent failure (cannot encode, record rejected) is parked in MongoDB `failed_events` (consumer name `relay`, kept so old parked records still resolve) and counts as done; with no store it fails without retry. Every attempt is counted in `event_publish_total{event_type,outcome}` (`sent`, `retry`, `parked`, `failed`).
- `HandOffAll` / `HandOffOutcomes` / `HandOff` / `Publish` / `PublishEventWorkflow`: `HandOffAll` starts ONE detached child (parent close policy abandon) for the events of one outcome and returns once it has started, so the parent finishes while the publish is still retrying. The child (`PublishEventWorkflow`, input `Events`) publishes the events one after another in the given order; each is retried without limit and the next starts only once it is acknowledged (or parked), so the events of one outcome never reach Kafka reversed. An event that fails without retry (no dead-letter store) fails the child there and the events after it are not published. The child's id is `event-` + the first event's id, deterministic: a replay of the parent joins the child it started; a new run of the same parent id (a restart with `RetryFailedRuns`, a sweeper) whose child is still retrying gets "already started", which `HandOffAll` treats as success (that child publishes the same events); a new run whose child already finished starts another publish of the same event ids, which the keyed consumers absorb. `HandOffOutcomes` concatenates several outcomes (each `Event` first); `HandOff(ev)` is `HandOffAll` of one event. Never call `HandOff` in a loop: separate children run in parallel and can reach Kafka in any order. `PublishRetry` is the retry policy of the publish.
- `ActorPropagator` / `WithActor` / `ActorFrom`: a Temporal context propagator that carries the authenticated user from the request that starts a flow to its activities, so an event keeps its `actor_id` (RFC §6.4). `libs/temporal.Connect` registers it on every client; the API runners set `TemporalRunner.Actor`.
- `Register`: puts the publish workflow and activity on a worker.
- `eventflowtest.Inline`: a `Runner` and `Starter` that runs each workflow's database step in process and records the events instead of publishing, for handler and consumer integration tests.

## Rules

- Names and the JSON shape of `EventInput` are wire format (Temporal stores them in history): never rename without a versioning plan.
- `Seq` is the schema's `event_seq` value taken in the writing transaction; consumers' `last_event_seq` guards compare it.
- The database step must go through `step.Run`, so a Temporal retry cannot change the data twice or lose the event.
- A workflow id names one request, not the business entity: business uniqueness stays with the database's constraints.
- Alert on `event_publish_total{outcome="retry"}` rising for several minutes: unlimited retries hide an outage unless something is watching (`EventPublishRetrying`, `EventPublishFailed`).

Tests: `go test ./...` (Temporal's in-process test environment, no Docker); `go test -tags integration ./...` for `step.Run` and `step.NextSeq` against Postgres (`step/step_integration_test.go`).
