# libs/asynqx

A thin wrapper over [Asynq](https://pkg.go.dev/github.com/hibiken/asynq) (Redis-backed job queue) for SmartCourse background jobs: ADR-0013 (why Asynq), ADR-0014 (Kafka to Asynq handoff for notifications only), RFC §6.6, §6.7, §10.2, §12.3.

Built against Asynq v0.26.0 (MIT). Pure Go, no cgo. Its non-test imports of other SmartCourse modules are `libs/logging` and `libs/telemetry` (spans, the `traceparent` task header, `Inspector.Gauges`); it does not import `libs/mongostore`: callers wire failed-event parking through the hooks below. (`testenv` is test-only.)

**Used by** the workers that run Asynq: `identity-worker`, `course-worker`, `analytics-worker` and `notification-worker` (each in its own queue namespace, see below), directly and through `libs/jobs`; `identity-api` only enqueues (the link mails, in identity's namespace).

## Client: idempotent enqueue

```go
c := asynqx.NewClient(asynqx.RedisClient(addr, "", 0))
defer c.Close()

res, err := c.Enqueue(ctx, asynqx.Job{
    Type:      "notification:send",
    Payload:   body,
    ID:        asynqx.DeterministicID("notification", eventID, recipientID), // required
    Queue:     asynqx.QueueCritical,
    MaxRetry:  8,
    Timeout:   20 * time.Second,
    Retention: 24 * time.Hour,
})
// res.Duplicate == true: the same logical job was already queued; not an error.
```

`ID` is required and must be derived from what makes the job logically unique. A repeat enqueue is a no-op and reports `Duplicate`. This only suppresses duplicates; it does not make delivery exactly-once (RFC §6.6: a rare duplicate send remains possible and is accepted).

Scope of the guarantee: a task ID is free again once its task is deleted. A completed task is deleted immediately unless `Retention` is set, so set `Retention` to the window in which duplicates must stay no-ops. An archived (exhausted) task keeps its ID until it is deleted from the archive.

Defaults: queue `default`, `MaxRetry` 5 (`NoRetry: true` for none), `Timeout` 30s.

## Server

```go
srv, _ := asynqx.NewServer(asynqx.ServerConfig{
    Redis:           redis,
    Concurrency:     10,                 // RFC §10.2; default 10
    ShutdownTimeout: 30 * time.Second,
    OnExhausted: func(ctx context.Context, f asynqx.FailedTask) {
        // park f as a failed event; keep it short
    },
})
srv.Handle("notification:send", handler)
err := srv.Run(ctx) // blocks; cancel ctx to drain
```

- **Queues** `critical:default:low` at 6:3:1, weighted (not strict priority), so `low` is never starved. Override with `Queues`.
- **Bounded concurrency**: `Concurrency` is the cap on simultaneously running handlers for the server. Asynq has one pool per server, so RFC §10.2's per-queue sizes (10/5/3) need one `Server` per queue: use `Servers` (below). The sum of all pools must stay below the database `MaxOpenConns`.
- **Retry delay**: `Base * 2^n` capped at `Max`, with jitter that only shortens (default 2s, 10m cap, 20%). Asynq stores the retry time with one-second resolution, so a retry can run up to a second earlier than the exact delay.
- **Graceful shutdown**: cancelling the context to `Run` stops pulling new tasks and waits up to `ShutdownTimeout` for in-flight handlers. At the deadline their contexts are cancelled and the tasks return to the queue to be retried (at-least-once, so handlers must be idempotent).
- **OnExhausted** is called once, on the final failed attempt (retries used up, or the handler returned `asynqx.SkipRetry`), before Asynq archives the task. A task whose handler returns `asynq.RevokeTask` is a deliberate discard and does not call it. A handler that returns `asynqx.ErrDiscard` (or wraps it) ends the task at once and calls the hook, then the task is deleted instead of archived: use it for a payload that must not stay in Asynq's archive (90 days), such as a secret link. If the process dies between the final attempt and the hook, the hook is not replayed.
- **Sensitive tasks.** `Servers.RegisterSensitive` (or `Server.HandleSensitive`) registers a task type whose payload must not outlive it. A failure the handler sees on its last attempt (an error, `SkipRetry`, a panic, or the task's timeout) is wrapped in `ErrDiscard`, so `OnExhausted` still runs once and the task is deleted at once instead of archived. Earlier attempts retry as usual. For the timeout, the handler's context ends a little before the task's own deadline (a tenth of the time left, at most 1 s). Asynq archives a task that reaches its deadline whatever the handler returns, so the handler has to return first; a handler that returns just as that deadline passes keeps its own result. A lease expiry (the worker was killed, or Redis was lost for longer than the lease) or an `Inspector.CancelProcessing` can still let Asynq archive the task without the handler. The owner sweeps those with `Inspector.DeleteArchivedOfType`; identity-worker's sweep removes archived link mails within about a minute.
- **`Inspector.DeleteArchivedOfType(queue, taskType, limit)`** deletes the archived tasks of one type in one (namespaced) queue, looking at no more than `limit` archived tasks, oldest first, and returns how many it deleted. Archived tasks of other types are left alone.
- **`ExhaustedHandler(log, park)`** is the ready-made `OnExhausted` the workers use: it logs the task at ERROR, then calls `park` (the worker's failed-events sink) and logs the result; a park error is logged, never raised.
- **Panics** in a handler are recovered and returned as an error wrapping `asynqx.ErrPanic`: an ordinary failure (retry, then `OnExhausted`), never a crash. `Server.PanicCount()` counts them.

## Queue namespaces

Services that share one Redis database must not share queue names: a server of service A pulls B's task, finds no handler and archives it (lost work). Set the namespace once per service, to its name:

```go
ss, _ := asynqx.NewServers(asynqx.ServersConfig{Redis: redis, Namespace: "course", ...})
sc, _ := asynqx.NewScheduler(asynqx.SchedulerConfig{Redis: redis, Namespace: "course"})
c := asynqx.NewClient(redis, asynqx.WithNamespace("course"))
i := asynqx.NewInspector(redis, asynqx.WithNamespace("course"))
```

Callers keep the logical names (`QueueCritical`, ...) in `Pools`, `Register`, `Job.Queue` and `Entry.Queue`; Redis holds `course:critical` etc. The prefixed name is reported back (`Servers.Queues()`, `Result.Queue`, `QueueStats.Queue`, the `queue` metric label) and is rejected as an input, so another namespace's queue cannot be named. Tick task IDs include the namespace (`TickIDIn`), so the same job name scheduled by two services does not dedupe. A namespace is `[a-z][a-z0-9_-]{0,31}` or empty (no prefix, the default).

## Servers: one pool per queue

```go
ss, _ := asynqx.NewServers(asynqx.ServersConfig{
    Redis: redis,
    Pools: map[string]int{asynqx.QueueCritical: 10, asynqx.QueueDefault: 5, asynqx.QueueLow: 3}, // nil means these (RFC §10.2)
    Backoff: asynqx.BackoffConfig{Base: 2 * time.Second, Max: 10 * time.Minute, Jitter: 0.2},
})
_ = ss.Register("notification:deliver", asynqx.QueueCritical, func(ctx context.Context, payload []byte) error { ... })
_ = ss.Run(ctx) // starts one server per queue; cancel ctx to drain them all
```

**Retry timing.** Asynq moves a task whose retry is due back to pending only when its delayed-task check runs, and its own default for that is every 5 seconds. With that default every retry gap collapsed to about 5 s whatever `Backoff` said (the E07 run saw 1 s, 2 s and 4 s become about 5 s each). `DelayedTaskCheckInterval` (zero means `DefaultDelayedTaskCheckInterval`, 1 s, which is also the resolution Asynq stores retry times at) now keeps a retry within about a second of when the backoff schedules it; `TestServers_RetryGapsFollowTheBackoffWithDefaultCheckInterval` pins it against a real Redis. Jitter only shortens a delay.

Asynq's concurrency is per server and the weights only split one shared pool, so a server per queue is what gives critical, default and low their own bounded pools: a slow `low` job cannot occupy a `critical` slot. The 6:3:1 weights therefore do not apply inside `Servers` (each server serves one queue); they remain the default for a single multi-queue `Server`. A queue left out of `Pools` is not consumed at all.

`Register` takes the payload bytes, not an `*asynq.Task`, so a package (the notification dispatcher, the scheduled jobs) can export `TaskType...` and a `func(ctx, payload []byte) error` without importing Asynq. A task type belongs to one queue, registering it twice is an error, and `Register` must precede `Start`. Retry and backoff policy (`Backoff`, or `RetryDelay`) and `OnExhausted` are shared by all pools; the retry budget itself is per job (`Job.MaxRetry`, `Entry.MaxRetry`). `Shutdown` drains the pools in parallel, so the wait is one `ShutdownTimeout`, not three. `Start` does not fail when Redis is unreachable (Asynq retries its connection and logs); it fails only on local misconfiguration.

Pool sizes must be chosen against the database pool: the pools whose handlers use Postgres, plus whatever else the process runs on that pool (its consumers; on an API, the requests and the internal API steps), must fit in `MaxOpenConns` (RFC §10.2). This package cannot see which handlers do.

## Inspector (feeding metrics)

```go
insp := asynqx.NewInspector(redis)
stats, _ := insp.Stats() // critical, default, low
for _, s := range stats {
    queueDepth.WithLabelValues(s.Queue).Set(float64(s.Depth())) // asynq_queue_depth
    retryCount.WithLabelValues(s.Queue).Set(float64(s.Retry))   // asynq_retry_count
}
```

`Retry` is the size of the retry set (failed, waiting for the next attempt), a gauge. If a counter of retry events is wanted instead, count in the handler from `asynqx.MetaFrom(ctx).Retried`. A queue that has never held a task reports zeros.

## Scheduler (periodic jobs)

```go
sc, _ := asynqx.NewScheduler(asynqx.SchedulerConfig{Redis: redis})
_ = sc.Register(asynqx.Entry{Name: "identity:restart-activations", Spec: "* * * * *", Type: "identity:restart-activations"})
_ = sc.Run(ctx)
```

This is a cron loop (`robfig/cron`, the library Asynq's own scheduler uses) feeding `Client.Enqueue`, not `asynq.Scheduler`. Asynq's scheduler fixes a task's options at registration, so it cannot give each tick its own task ID; rewriting the options per tick from its pre-enqueue hook was tried and the race detector caught Asynq's heartbeat reading them concurrently. The trade-off: entries do not show up in Asynq's scheduler view (asynqmon).

Run it in every worker replica. Each tick's task ID is derived from the entry `Name` and the tick time (`TickID`), so N replicas produce one task per tick; the others get a no-op (`DuplicateCount`). Rules that follow from this:

- `Spec` is a 5-field cron expression or `@hourly`/`@daily`. `@every 60s` is rejected: it counts from each process's start time, so replicas would never agree on a tick. For every minute use `* * * * *`.
- `Name` must be identical on every replica and unique per entry; a repeat in one process is `ErrDuplicateEntry`.
- Replicas must agree on the wall clock within `TickSkewTolerance` (10s). Completed tick tasks are retained for `TickRetention` (5 min) so a late replica cannot re-enqueue a tick that already ran.
- Entries default to the `low` queue.

## Tests

`go test ./...` runs the unit tests. `go test -tags=integration ./...` needs Docker (real Redis through `libs/testenv`, which also starts Postgres) and takes about 30 seconds, most of it the retry and scheduler tests: Asynq's one-second retry resolution and a real cron minute boundary cannot be sped up.

The weighted-queue test samples 500 dequeues at concurrency 1 and allows +-0.10 / +-0.10 / +-0.06 around 0.6 / 0.3 / 0.1 (4.5 to 5 standard deviations of the binomial share, see the comment on the test).

## Observability

Each handler attempt runs in a span (`<type> process`) and its context carries a `job_id` logger (`logging.Correlated(ctx)`). A handler that returns nil makes one INFO line, `job completed` (type, duration_ms, job_id, trace_id, span_id, and queue when the logger carries it, as under `Servers`). `Client.Enqueue` called with a context that carries a trace (a valid span context, local or remote) starts an enqueue PRODUCER span and puts its `traceparent` in the Asynq task **headers** (asynq v0.26 `NewTaskWithHeaders`), not the payload, so the payload, the deterministic task id and old queued tasks are unchanged; `Server.Handle` reads the header and the attempt's span is a child of the enqueue span in the same trace. A context with no trace (the scheduler, any untraced caller) adds nothing and the job starts its own trace. `Inspector.Gauges(metrics)` feeds `asynq_queue_depth` (pending + scheduled) and `asynq_retry_count` for `telemetry.StartPoller`.
