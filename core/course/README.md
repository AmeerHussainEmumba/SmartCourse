# core/course

The course service: categories, courses and their versions, the public catalogue, enrollment, progress and certificates. One Go module, two binaries, one Postgres schema.

> The schema was rebuilt in the schema redesign (`migrations/course/000001_course`, ADR-0040); every route and workflow below runs on it.

| Binary | What it is |
|---|---|
| `cmd/course-api` | The public HTTP API (below), and an internal listener serving the publish flow's steps to the orchestrator. Starts `PublishCourseWorkflow`; never runs it. |
| `cmd/course-worker` | The Kafka consumer (`course-user-directory`) and the scheduled jobs (housekeeping, stale-publish release). It runs no Temporal worker and publishes no events (ADR-0039). |

Both boot through `libs/runtime` and serve `/metrics`, `/health/live` and `/health/ready` on the INTERNAL listener (`METRICS_HTTP_ADDR`, default `:9100`). `course-api` also serves its public health routes on the API port, and never `/metrics`.

## Routes (course-api, `/api/v1`)

Every call that starts a workflow answers 202 at once, with a `Location` header naming its status read; the status read answers 200 with the current state (owner decision 2026-12-28, ADR-0048). Cheap checks (auth, ownership, input, the resource exists) still answer 4xx at once. A refusal from a workflow comes back on the status read: `status` rejected or failed with `reason` and `message` for an enroll, or `last_request` `{action, status, reason, message}` on a row that the request did not change.

| Route | Who | What |
|---|---|---|
| `GET /categories` | anyone | the categories, by name |
| `POST /admin/categories`, `DELETE /admin/categories/{id}` | admin | create (names unique ignoring case); delete moves the courses to `Misc`, which cannot be deleted (409 `fallback_category`), through `DeleteCategoryWorkflow`: 202 `{id, status: deleting}` with `Location: GET /admin/categories/{id}`; 404 at once for an unknown id |
| `GET /admin/categories/{id}` | admin | the status read of a delete: `active`, `deleting` or `deleted`; a refused delete (such as `not_authorized`) is `last_request`. With the row gone, `deleted` comes from the delete's run in Temporal, whatever its end (only that workflow deletes a category, so a run that failed after its change committed still reads `deleted`), so after the namespace's retention it is 404 |
| `GET /courses`, `GET /courses/search?q=` | anyone | live, unarchived courses as cards with seat counts; keyset cursors; filters `category_id`, `level` |
| `GET /courses/{id-or-slug}` | anyone / owner / admin | a UUID from a signed-in instructor or admin is the owner's view (live and draft, with ids); anything else is the public outline, with lesson content and asset keys only for the owner, admins and enrolled (not withdrawn) students. Slugs never parse as UUIDs and are never `search` (made `search-course`). |
| `POST /courses` (Idempotency-Key) | instructor | a course and its first draft; the slug comes from the title. The answer is read inside the creating transaction, so a course that committed always answers 201 (and its Idempotency-Key is kept) |
| `PATCH /courses/{id}` | owner | category and enrollment limit, replaced together: `category_id` is required and an omitted or null `enrollment_limit` means no limit |
| `POST`, `PATCH /courses/{id}/draft` | owner | a draft copied from live (keys kept); the draft's title, description, level |
| `POST /courses/{id}/modules`, `PATCH`, `DELETE /modules/{id}`, `POST /modules/{id}/lessons`, `PATCH`, `DELETE /lessons/{id}` | owner | draft content; positions stay 0..n-1, a moved lesson keeps its `lesson_key`; every edit answers 409 while a publish runs on the draft. An omitted `position` on POST adds at the front (0); a position past the end appends. On `PATCH /lessons/{id}`, `module_id` of another module without a `position` moves the lesson to that module's end; its own module without a `position` leaves it in place |
| `POST /courses/{id}/prerequisites`, `DELETE .../{prerequisiteId}` | owner | prerequisites must be published, not archived, and make no cycle |
| `GET /courses/{id}/students` | owner | active students, newest first, names from `user_directory` |
| `GET /courses/{id}/draft/changes` | owner | lessons the draft adds and removes (by `lesson_key`) and the active students affected |
| `POST /courses/{id}/publish[?confirm_removals=true]` | owner | 202 with the run and `Location: GET /courses/{id}/publish-status`; a second click gets the running one; 409 `removals_not_confirmed` with the counts when lessons are removed unconfirmed |
| `GET /courses/{id}/publish-status` | owner | `draft` (never published), `publishing`, `live`, or `failed` with the step and reason |
| `PUT /courses/{id}/enrollment` | owner | open or close enrollment (a closed course shows as full) |
| `POST /courses/{id}/archive` | owner | 202 archiving with `Location: GET /courses/{id}` (a second click gets the running run) |
| `POST /courses/{id}/unarchive` | owner | 202 `{status: unarchiving, workflow_id}` with `Location: GET /courses/{id}`; 404, 409 `not_archived` and 409 `lifecycle_running` at once. The owner's view shows `course.archived` false once it commits, and `last_request` (action `unarchive`) while it is pending or after a refusal |
| `DELETE /courses/{id}` | owner | 202 deleting with `Location: GET /courses/{id}` (404 once deleted); 409 while another course lists it as a prerequisite |
| `DELETE /courses/{id}/students/{studentId}` | owner | withdraws the student (reason `removed`): 202 `{enrollment_id, course_id, student_id, status: withdrawing}` with `Location: GET /courses/{id}/students/{studentId}`; 404 at once when the student is not active in the course |
| `GET /courses/{id}/students/{studentId}` | owner | the status read of a removal: the student's newest enrollment in the course, `withdrawing` while the removal runs, a refusal as `last_request` |
| `POST /enrollments` (Idempotency-Key required) | student | 202 `{id, course_id, status: pending}` with `Location: GET /enrollments/{id}`. The id is a UUIDv5 of student, course and key, so the same key answers the same id. 400 for a missing key and 409 `course_unavailable` at once; the other refusals (`course_full`, `enrollment_closed`, `already_enrolled`, `prerequisite_not_met`, `not_authorized`) are `status: rejected` with a `reason` on the status read |
| `GET /enrollments`, `GET /enrollments/{id}`, `GET /enrollments/{id}/progress` | student (own) | newest first with title and lesson counts. One enrollment is the status read of enroll and withdraw: `pending`, `active`, `rejected`, `failed`, `withdrawing`, `withdrawn` or `completed`. Progress is completed lesson keys of the live version and a percent (100 once completed), with `status` (`completing` while the completion runs), `course_completed` and `last_request` |
| `POST /enrollments/{id}/withdraw` | student (own) | the withdraw workflow (reason `self`): 202 `{id, status: withdrawing}` with `Location: GET /enrollments/{id}`; 409 `enrollment_not_active` at once |
| `POST /enrollments/{id}/lessons/{lessonKey}/complete` | student (own, active) | 202 `{enrollment_id, lesson_key, status}` with `Location: GET /enrollments/{id}/progress`. `recorded`: an ordinary lesson, one transaction. `completing`: the last lesson, the completion workflow runs. `completed`: a repeat after completion. No certificate in the answer: read `GET /certificates` once progress shows `course_completed` |
| `GET /certificates`, `GET /certificates/{id}` | student (own) | |
| `GET /certificates/verify/{code}` | anyone (30 per minute per IP) | the name, title and date, for a third party |
| `POST /assets/upload-url` | owner | a presigned PUT for `courses/{id}/assets/{uuid}.{ext}` |

Not the owner answers 404; admins may read the owner's view but never change it.

User text that Postgres cannot store (a NUL character, bytes that are not UTF-8, a `\u0000` escape or a lone surrogate in lesson content), lesson content nested deeper than 32 levels, and content whose stored jsonb text reaches 64 KB are a 400 `validation_failed`, never a 503; in a public slug they are a 404. A request body is checked before any lookup, so a bad body answers the same for every id.

## Data and independence

Both binaries connect as the Postgres role `svc_course` (`POSTGRES_DSN`, `POSTGRES_SEARCH_PATH=course,public`). The service owns `course.*`: categories, courses, course_prerequisites, course_versions (one `live` and one `draft` slot per course), modules, lessons, enrollments, lesson_progress, certificates, user_directory, flow_results, idempotency_keys and the `event_seq` sequence. The schema has no foreign key into another schema: names come from `course.user_directory`, fed by identity's events. The service imports no other service, only `libs/*` (`scripts/check-module-graph.sh`).

Locking: lock in its own statement, then read; one order everywhere (advisory course locks in id order, then courses, then versions, then child rows).

## Publishing (sequence doc, flows 7 and 8)

`POST /courses/{id}/publish` locks the course and the draft, claims the draft for a run (`workflow_id` = `publish-<draft>-<request>`, `publish_started_at`), then starts `PublishCourseWorkflow` on the publish queue with the deadline `promote_by` (`publish_started_at` plus 15 minutes) and no execution timeout, so a committed Promote is always followed by its `course_published`; the workflow does not begin Promote after the deadline. If the start fails the claim is dropped and the caller gets 503. A second click starts the stored run again, which joins it, or starts it if course-api died between the claim and the start; the deadline still counts from the claim. While a run holds the draft every edit answers 409. The orchestrator calls the steps in `handlers/internalapi`; each checks, under the draft lock, that the calling run still owns the draft:

- **Validate:** a title, at least one lesson, at most 50 modules and 100 lessons per module; a failure is final.
- **VerifyAssets:** every `asset_key` is under this course (a foreign key is a final 422 before any MinIO call), then every key exists in MinIO. The keys are checked by a pool of at most `AssetCheckWorkers` (8) goroutines fed by a channel (`CheckAssets`); the first missing asset or store error cancels the other calls, and the pool has stopped before the step answers. A missing asset is retried, then recorded.
- **BuildOutline:** builds the draft's outline from its rows under the draft lock, to check it reads. It writes nothing; no draft's outline is ever cached.
- **Promote** (deciding): re-reads the instructor's authorization entry (refused if not an active instructor), then under the course's exclusive advisory lock deletes the live version, makes the draft live, sets `first_published_at` once and describes `course.course_published`. Its result names the version it replaced (`previous_version_id`). Search follows in the same commit: it reads the live version's generated `search_vector`, so there is no search step and no moment where search and the live version differ. Promote does not touch the cache Redis (it still reads the instructor's auth entry). Progress carries over by `lesson_key`.
- **RefreshCache** (after Promote, beside the hand-off of `course_published`): if the version is still the course's live version, writes its outline key (`clients/outlinecache`) from Postgres and drops the replaced version's key. If not (a newer publish, or the course was deleted), it changes nothing. A Redis error answers 503 and the step is retried. The catalogue reads live outlines through the cache by version id and falls back to Postgres, so a refresh that never succeeds only costs a cold first read. Put and Drop are both attempted (a failed Put does not skip the Drop; the error is returned after). A replaced version's key (course content, no personal data, never served: reads use the live version's key) can still remain until `outlinecache.TTL` (24 h) when RefreshCache runs out of tries, when a superseded run's Put lands after a newer run's Drop, or when a catalogue read-through re-puts a row that was replaced meanwhile.
- **Release:** only while the run still owns the draft: unlocks it, records `<step>: <reason>` in `publish_error` (shown by publish-status), describes `course.publish_failed`. It does not touch the cache Redis. The live version is never touched by a failure.

course-worker's stale-publish job (`JOBS_RECONCILE_PUBLISHES_INTERVAL`, 1 m) starts `ReleasePublishWorkflow` for drafts still locked 17 minutes after their publish started (again if an earlier release run closed without completing). A run still retrying Promote then races the Release under the draft lock; one wins and the other changes nothing. Promote of a course deleted meanwhile is refused as `publish_superseded`.

## Enrollment (sequence doc, flows 11, 12 and 14)

- **Enroll** (`EnrollWorkflow`, id `enroll-<enrollment id>`; the enrollment id is `courseflow.EnrollmentID`, a UUIDv5 of the student, the course and the Idempotency-Key, and the memo holds the student and course ids): course-api answers 202 without waiting, and `GET /enrollments/{id}` reads the row or, with no row, looks the run up (pending, rejected, failed). If the row already exists, a repeat starts nothing. The step re-reads the student's authorization entry (before any lock), then under the course's shared advisory lock (and the course row lock when there is a seat limit) refuses an unpublished or archived course, a closed one, a student holding the course's certificate, missing prerequisites (a certificate of each prerequisite), and a full course; the partial unique index refuses a second live enrollment. Seats are active enrollments only.
- **Withdraw / remove** (`WithdrawWorkflow`, `withdraw-<enrollment>` or `remove-<enrollment>`, started with `RetryFailedRuns`: a refused or failed run can run again): the status reads show `withdrawing` while it runs. The step re-reads the actor's entry and ends the active enrollment; the row stays and the student may enroll again.
- **Lessons:** an ordinary lesson is one transaction (shared advisory lock, enrollment row lock, the key must be in the live version; no event). The lesson that finishes the course rolls back and starts `CompleteCourseWorkflow` (`complete-<enrollment>-<lesson>`, with `RetryFailedRuns`: a double click joins the run, a click after a refusal runs it again, a completed run is not repeated) and answers 202 `completing`; progress looks that run up while exactly one live lesson is left. The step records it, counts again (a publish may have added a lesson) and completes the enrollment with its certificate (name and title copies, a 12 character code). A repeat after the completion has committed is answered 202 `completed` by course-api itself, with no workflow, when the lesson is recorded for the completed enrollment; a lesson it never recorded is refused with 409 `enrollment_not_active`. A click on a lesson already recorded that leaves nothing to do while the enrollment is still active (its completion answered not finished because a publish added a lesson, and a later publish removed it, before the recheck completed the student) starts the completion as `complete-<enrollment>-<lesson>-<live version id>` (`courseflow.CompleteAgainWorkflowID`), since the lesson's own id has completed and would not run again; the step is idempotent, so a recheck racing it completes the course once. A student whose name is not in `user_directory` yet is refused with `name_pending`, writing nothing (the workflow retries that for about 15 s first); progress shows it as `last_request`.
- **Recheck:** after a publish that removed lessons, `RecheckCompletionsWorkflow` completes, 500 enrollments a step, every active student who has now done every live lesson. A student whose name is not in `user_directory` yet is skipped and counted as waiting; the workflow then runs another pass over the course (30 s later, doubling to at most 1 h) until nobody is waiting, for at most `courseflow.RecheckMaxPasses` (48) passes, about 41 hours, which always spans a 07:00 stats check whose `user_directory` repair restores a missing name. A student still waiting after the last pass is a fault: the workflow stops with a non-retryable `RecheckGaveUp` error and logs the course and the count, instead of scanning for ever.

## Lifecycle (sequence doc, flows 15 to 17)

Archive and delete claim `courses.lifecycle_workflow_id` (only if empty, course row locked) and start their run on the course queue; a second click starts the same run again (joining it while it runs, starting it anew if it failed, was terminated or timed out). The first step decides, on every first run, also for a delete of a course archived earlier: it re-reads the instructor's entry unless a role change started the run (`archive-<course>-system-<request>`; a refusal clears the claim), then under the course's exclusive advisory lock checks the run still holds the course, refuses a delete of a required course, and sets `archived_at` (`course_archived`). Every later step re-checks the claim under the shared advisory lock: withdraw batches of 500 (`student_withdrawn`, reason `archived` or `deleted`), then for a delete batches of enrollment deletes, the course row (`course_deleted`; certificates stay) and its MinIO files; an archive ends by clearing the claim. Unarchive is one step (`course_unarchived`), run as `unarchive-<course>-<archived_at in µs>` with `RetryFailedRuns`; the call answers 202 and the owner's view is its status read; withdrawn students stay withdrawn. The archive, withdraw-batch, enrollment-delete-batch and course-delete steps store their results per workflow id (and batch number within the phase), not per run: a run started again from the start gets the stopped run's decision and committed batches back, events included, and hands those events off again (same event ids; consumers are idempotent). When identity suspends or deletes a user, the orchestrator withdraws their enrollments through `StepWithdrawStudentBatch` (reason `suspended` or `user_deleted`) and, for an instructor, claims their live courses for system archives through `StepClaimInstructorArchives`. When an active instructor's role changes to another (DR-036), the same claim (`Demoted`) starts archives named `archive-<course>-demoted-<request>`, which set `archive_cause = demoted` (migration `000002`; NULL for the owner's archive and a suspension's, cleared by any unarchive); their students are withdrawn with reason `archived` as in any archive, their own enrollments are untouched. When the user becomes an active instructor again, `StepUnarchiveDemoted` unarchives exactly those courses (`course_unarchived` each, its event id named by the course and the promotion; withdrawn students stay withdrawn), lets go of any a demotion's archive has claimed but not yet archived (the claim is cleared; that archive ends having changed nothing, its students stay enrolled), and counts as waiting any a demotion's archive (after archiving) or a delete still holds. Every role-change step first raises the user's `role_change_seqs.last_seq` (migration `000003`) to the change's seq and stops when a newer change is recorded (`StepRecordRoleChange` records a non-instructor's reactivation), so a role change whose course side starts late never undoes a newer one. course-worker restarts a run whose course row has not been written for 10 minutes (by its own id; a run still going is joined, so a long run is merely re-joined each tick) and deletes, hourly, uploaded files older than a day that no lesson names, checking each course's files under the course's advisory lock, row and draft row so a lesson edit naming one meanwhile keeps it. A run stopped after the course row was deleted (`course_deleted` committed, not handed off) is found by no job; see DR-039.

## Stats check (sequence doc, flow 21)

`services/stats` serves the orchestrator's twice-daily check on the internal API: published course ids, each course's status and active, completed and withdrawn counts (no locks), and the repair: under the course's shared advisory lock and a share lock on the course and one page of its enrollments (one statement), a full-state `resync.enrollment_state` for every row analytics has wrong or lacks and a `resync.course_state` when the status differs, each with an `event_seq` taken under the lock; rows analytics has that course does not are returned for analytics to delete. At 07:00 the orchestrator compares user_directory with identity row by row: course answers a page of rows (by id range or ids) as digests of each name salted with the run's id. The directory consumer also applies `resync.user_state`; an event with an empty name (identity's resend of a deleted user) keeps the stored name, which certificates need, and still advances `last_event_seq`.

## Events

| Direction | Event | Where |
|---|---|---|
| produces | `course.course_published` (course, version, title, instructor), `course.publish_failed` (also the step and reason) | described by the Promote and Release steps, published by the orchestrator |
| produces | `course.course_archived`, `course.course_unarchived`, `course.course_deleted` | the lifecycle steps |
| produces | `course.category_deleted` (category id; the admin is the actor), keyed by the category id | the category delete step (`DeleteCategoryWorkflow`) |
| produces | `enrollment.student_enrolled` (with the course title), `enrollment.student_withdrawn` (title, reason, time), `progress.course_completed` (course and title) then `progress.certificate_issued` | described by the enrollment steps, published by the orchestrator |
| consumes | `identity.user_activated`, `identity.user_role_changed` (full-state) | consumer `course-user-directory`: upserts the name, guarded by `last_event_seq`, so a late or repeated event changes nothing. It is a keyed handler (`delivery.NewKeyedHandler`) (as every handler now is). A suspended or deleted user's row stays (certificates still need the name). |

Each consumer name is its own Kafka consumer group and also reads `retry.<consumer-name>`.

## Jobs (course-worker, Asynq on the low queue)

| Job | Interval config |
|---|---|
| Idempotency-Key pruning (24 h after `created_at`, 5000 rows a batch) | `JOBS_IDEMPOTENCY_PRUNE_INTERVAL` (1 h) |
| `flow_results` pruning | `JOBS_PRUNE_INTERVAL` (1 h); `FLOW_RESULTS_RETENTION` |
| stale-publish release (`ReleasePublishWorkflow` for drafts locked past `publishflow.ReleaseAfter`) | `JOBS_RECONCILE_PUBLISHES_INTERVAL` (1 m) |
| restart of stopped archives and deletes (claim unchanged for 10 minutes) | `JOBS_RECONCILE_PUBLISHES_INTERVAL` (1 m) |
| unused-file cleanup (MinIO objects older than a day that no lesson names) | `JOBS_PRUNE_INTERVAL` (1 h) |

## Layout

Folders are by role first, then by subject.

```
core/course/
├── cmd/course-api/, cmd/course-worker/   entry points: main.go, wiring and the Dockerfile
├── controllers/v1/<subject>/             routes (category, course, enrollment with certificates)
├── handlers/v1/<subject>/                HTTP handlers (category, catalogue, course, enrollment, certificate); handlers/v1/request.go holds the shared helpers
├── handlers/internalapi/                 the publish and enrollment steps the orchestrator calls
├── services/<subject>/                   business logic (category, catalogue, course, enrollment, certificate)
├── repository/<subject>/                 database access (category, catalogue, course, directory, enrollment, certificate)
├── consumers/directory/                  the user-directory consumer
├── jobs/                                 scheduled jobs
├── clients/objectstore/                  S3/MinIO client for upload URLs and VerifyAssets
├── clients/outlinecache/                 outlines per version in the cache Redis
├── domain/                               business types and errors
├── api/v1/                               request and response JSON types
├── mappers/                              domain to api/v1 conversions
└── test/                                 coursetest (setup and seed helpers), miniotest (MinIO container)
```

Dependencies point one way: controllers → handlers → services → repository → domain; handlers never import a repository (`.golangci.yml`, depguard).

## Run

```
go run ./core/course/cmd/course-api
go run ./core/course/cmd/course-worker
docker build -f core/course/cmd/course-api/Dockerfile .
docker build -f core/course/cmd/course-worker/Dockerfile .
```

Config is `libs/config` (see `env.example`). The worker needs Postgres, Redis and the Kafka brokers at start-up (it exits with a message naming the missing piece; it needs no Schema Registry, since it publishes nothing), and optionally MongoDB (`MONGO_URI`, dead-letter parking). MinIO (upload URLs) is `course-api`'s concern; without it `POST /assets/upload-url` answers 503.

## Tests

`go test ./...` (unit) and `go test -race -tags=integration -count=1 ./...` (Docker: Postgres, Redis, Kafka, MongoDB, MinIO, all through `libs/testenv`). Service tests run as the real role: `env.DB = env.ServiceDB(t, "course")`, so a test that touched another schema, or an unqualified table of another service, would fail. `test/coursetest` makes courses and live versions without the publish workflow (until it returns in PR 4). The cross-service paths are container E2E tests, not in this module.
