# workflows/course

The course flows (sequence doc, flows 11, 12 and 14). Names, ids and inputs are in `libs/contracts/courseflow`.

- `EnrollWorkflow`, `WithdrawWorkflow`, `CompleteCourseWorkflow`: one step each through `eventflow.Change` (the step's events are handed to detached publishes in order: `course_completed` then `certificate_issued`). course-api waits on them.
- `RecheckCompletionsWorkflow`: started by the publish workflow when Promote removed lessons; one Recheck step per batch of 500 active enrollments (keyset on the enrollment id), its events handed off, continue-as-new when Temporal suggests it, carrying only the cursor. A pass that ends with students waiting for their name (`Rechecked.Waiting`) continues as new with the next pass number; that run sleeps (`courseflow.RecheckRetryDelay`: 30 s, doubling, at most 1 h) and pages through the course again. Each pass is its own run, so its steps get new `flow_results` keys; each run is bounded by `courseflow.RecheckRunTimeout` (24 h, inside the 7-day prune). Registered on the course and the publish-flow workers (`RegisterRecheck`).

- `ArchiveCourseWorkflow` and `DeleteCourseWorkflow` (flows 15 and 17): the deciding archive step (a refusal ends the run), then on a disconnected context with unlimited retries the withdraw batches, for a delete the enrollment delete batches, the course row and its files (a files failure is logged; the cleanup job removes what is left), for an archive the end of the claim. Phases survive continue-as-new. `UnarchiveCourseWorkflow` (flow 16) is one step through `eventflow.Change`.

Tests: `workflows_test.go` (results, hand-offs, rejections, retries, the recheck's retry pass) and `core/orchestrator/activities/course_test.go` and `publish_test.go` (over HTTP against a fake course service, including the recheck paging). The steps are tested against Postgres in `core/course/services/enrollment`.
