# core/notification

The notification service: it turns events into email without ever blocking the event stream on a mail server (ADR-0014). One Go module, one binary (`notification-worker`), one Postgres schema (`notification`). It imports only `libs/*`, never another service (`scripts/check-module-graph.sh`).

| | |
|---|---|
| Module | `github.com/AmeerHussainEmumba/SmartCourse/core/notification` |
| Binary | `cmd/notification-worker` (no HTTP API; internal listener on `METRICS_HTTP_ADDR`, host port 9114 in compose) |
| Schema | `notification` (`migrations/notification/000001`): `recipients`, `deliveries` |
| Postgres role | `svc_notification`, `search_path` `notification,public` |
| Produces | nothing: no events, no workflows |
| Consumes | `identity.user_activated`, `identity.user_role_changed`, `enrollment.student_enrolled`, `enrollment.student_withdrawn`, `course.course_published`, `course.publish_failed`, `progress.course_completed`, `progress.certificate_issued`; consumer group `notification-dispatcher` plus `retry.notification-dispatcher` |

## Data (schema redesign)

- **recipients:** each user's email, name and status from identity's full-state events; an event whose `event_seq` is not newer than the row's `last_event_seq` changes nothing. A user who is not active gets no mail.
- **deliveries:** one row per mail, primary key `(event_id, kind, recipient_id)`, so a redelivered event queues nothing new. Status `pending`, `sent` or `failed`; a row is being sent while `claimed_at` is younger than the lease. Marking it sent clears `params` and `traceparent` (a CHECK refuses a sent row that keeps them). Every row is deleted 30 days after `created_at`, whatever its status.
- No `processed_events`, no course titles table: every event that causes a mail carries the course title.

## Flow

```
Kafka source topics + retry.notification-dispatcher
   -> consumers/dispatcher (keyed handler, one transaction): recipients upsert, deliveries insert
   -> services/delivery sweeper (every 2 s) -> Asynq critical queue -> Send -> SMTP provider -> sent
```

The consumer inserts no delivery for a recipient known not to be active; a mail for a user not seen yet waits (the sweeper skips it until the recipient arrives). `Send` claims the row (one more attempt), re-reads the recipient (no longer active: the row is deleted, nothing sent), renders the template (every user value sanitized), sends, and marks it sent. The SMTP client reads the recipient once more (`Message.BeforeSend`) after it has a pool slot and a live connection, just before `MAIL`, so a suspension or deletion during that wait still stops the mail. One committed inside the last SMTP exchange does not (DR-041); `MarkSent` then finds the row gone and logs a warning. A temporary failure (including a 5xx at the greeting, STARTTLS or AUTH, which is about the connection, not the message) keeps the claim for one lease; a permanent one (a 5xx reply to MAIL, RCPT or DATA, a bad address) marks it failed and Asynq archives the task; a row that used its attempts (288, a day at one a lease) is failed by the sweep.

Mails: welcome (user activated), enrollment confirmation, withdrawal (reason `self`, `removed`, `archived` or `deleted`; none for `suspended` or `user_deleted`, the student is not active), course published and publish failed (to the instructor), course completed, certificate issued.

### The duplicate-send window

Exactly-once delivery to an external system is impossible and is not claimed. A second mail can be sent when the provider accepted it but marking the row sent failed (the row stays claimed until the lease expires: `NOTIFICATION_REQUEUE_AFTER`, never below 2.5 minutes), or when an SMTP connection drops after the final `.` of DATA before the reply. The `Message-ID` is the delivery key, so a duplicate is recognisable.

## Internal API

notification-worker serves the 07:00 stats check's recipients step on an internal listener (`INTERNAL_API_ADDR`, default :8193, behind the service token): a page of recipients (by id range or ids) as digests of email, name and status salted with the run's id, for the row-by-row compare with identity. Repairs arrive as `resync.user_state`, which updates recipients and never sends mail.

## Layout

```
core/notification/
├── cmd/notification-worker/   entry point, wiring, Dockerfile
├── consumers/dispatcher/      the Kafka consumer
├── services/delivery/         sweeper, Send, templates, retention
├── repository/recipient/, repository/delivery/
├── jobs/                      the 30-day delivery prune
└── domain/                    kinds, delivery key, recipient
```

## The binary

`runtime.Main("notification-worker", wire)`. Components: `consumers`, `asynq` (critical, default, low pools from `ASYNQ_*`), `scheduler` (the prune job on `JOBS_PRUNE_INTERVAL`), `sweeper` (only with a provider), `mongodb` (only with `MONGO_URI`). Readiness: `postgres` and `redis` fatal; `kafka`, `mongodb` and `smtp` non-fatal.

- **Dead letters.** An event that exhausts `KAFKA_CONSUMER_MAX_ATTEMPTS` is parked in MongoDB `failed_events` when `MONGO_URI` is set; without it it is logged in full and dropped.
- **No mail for an old event.** An event older than the delivery retention less a day (29 days) queues no mail: its dedupe row may be pruned, so it could mail twice, and the mail is stale. This covers an admin replay of an event 29 to 89 days old, which audit-api still reports as `replayed` (the recipient copy is updated). The skip is logged at warn with the event id and counted (`dispatcher.StaleSkipped()`).
- **Provider.** `SMTP_HOST` unset: no provider, no delivery task, no sweeper; deliveries stay pending and a warning says so. Locally the provider is Mailpit (SMTP 1025, UI 8025).
- **Asynq namespace.** Queues are prefixed `notification:`.

## Tests

`go test ./...` (templates, mail injection, wiring) and `go test -race -tags=integration ./...` (Docker). `services/delivery/delivery_integration_test.go`: recipients by sequence, redelivery, no mail for a suspended user or for a suspension's withdrawals, waiting mail for an unknown recipient, every kind queued; sweep and send, sent rows cleared, no second send, the waiting mail once its recipient arrives, a recipient suspended before the send, temporary and permanent failures, exhausted attempts, retention; a stale claim writes nothing; a row inserted after its recipient's suspension; a suspension while the send waits for the provider (not sent) and one on the wire (sent, logged). `cmd/notification-worker`: the real `wire` through `runtime.Run` with a fake SMTP server (consumed from the source and retry topics, swept, mailed and marked sent; no provider; a permanent failure archived; an exhausted event parked in Mongo).
