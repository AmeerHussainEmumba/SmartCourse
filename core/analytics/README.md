# core/analytics

The analytics service: the platform and course figures of SmartCourse (PRD FR-5, UC-6, UC-7), built from events. One Go module, two binaries, its own Postgres schema (`analytics`), role `svc_analytics` with `search_path=analytics,public` and no access to any other schema. Analytics produces no events.

| Binary | What it does |
|---|---|
| `analytics-api` (`cmd/analytics-api`) | `/api/v1/analytics/*`: platform, popular courses, a course's figures and daily enrollments (the owner or an admin), issues (admins) |
| `analytics-worker` (`cmd/analytics-worker`) | the Kafka consumer that keeps the mirrors, and the course tombstone prune |

## Data (schema redesign, `migrations/analytics/000001`)

- `user_mirror` (role, status), `course_mirror` (instructor, status live, archived or deleted, and `published`), `enrollment_mirror` (course, student, status, dates): each write is guarded by `last_event_seq` (an event that is not newer changes nothing), so a late "enrolled" cannot undo "completed" and a redelivery is harmless. A deleted course is a tombstone (its enrollment rows go) kept 90 days, so a late event cannot bring it back. An archive or unarchive of a course analytics has not seen yet is recorded too (so a late publish cannot overwrite it); only `course_published` sets `published`, and a course never published (the course service also archives drafts) is never counted, listed or readable.
- `workflow_failures`: one row per failed workflow (keyed by the event id) with its step and reason, for the admin (UC-6).
- No stored totals and no `processed_events`: every figure is counted from the mirrors when asked.

## Reads

Every figure is counted on request and cached for 10 seconds in the cache Redis; one request per process refills an expired answer (singleflight). A database error answers 503, never zeros. Platform counts active students and instructors and live courses; average courses per active student counts enrollments not withdrawn. A course's figures: enrollments by status, completion rate (completed over enrollments not withdrawn), average time to complete; daily enrollments per day in Asia/Karachi over a bounded range (`from`, `to`, at most 366 days, default the last 30). A course's figures are readable by an admin or by its owner while that user is an instructor; a course that is unknown, deleted or never published is a 404 for everyone. Issues: failed workflows with step and reason between `from` and `to`, counts per workflow, and the dead-letter summary from MongoDB (`null` when `MONGO_URI` is not set; 503 when MongoDB cannot answer).

The twice-daily check that compares these figures with the owners and repairs what differs (sequence doc, flow 21) is `StatsCheckWorkflow` in the orchestrator. analytics-api serves its steps on an internal listener (`INTERNAL_API_ADDR`, default :8192, behind the service token, `handlers/internalapi` over `repository/check`): course figures and rows, deletes of rows the owner does not have, user counts. Repairs arrive as `resync.*` events on `resync.events`, applied by the same consumer under the same `last_event_seq` guard; a newer `resync.enrollment_state` overwrites every column of the row (dates, course, student), unlike enrollment events, which only fill in missing dates.

## Layout

```
core/analytics/
├── cmd/analytics-api/, cmd/analytics-worker/
├── consumers/aggregator/        the Kafka consumer (analytics-aggregator)
├── controllers/v1/stats/, handlers/v1/stats/, services/stats/
├── repository/mirror/           writes from events
├── repository/stats/            the counts
├── clients/failedevents/        the dead-letter summary over libs/mongostore
├── jobs/                        the tombstone prune
├── domain/
└── schemaisolation/             the service works on its own schema only
```

## Tests

`services/stats/stats_integration_test.go`: mirrors by sequence (late events, suspension, withdrawal not undone), platform, course figures, daily series, popular, archive and unarchive, delete with tombstone and late events, who may read; failures counted once. `schemaisolation`: the consumer and the reads on an analytics-only search path. `cmd/*`: the binaries through `runtime.Run` (consumed from the source and retry topics, readiness, MongoDB parking, the issues route with and without MongoDB).
