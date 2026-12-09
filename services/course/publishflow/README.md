# services/course/publishflow

`PublishCourseWorkflow`, its registration, and the contract `course-api` and `course-worker` share. Not a domain module and not a binary: `course-worker` registers it, together with the activities in `services/course/activities`, on one Temporal worker (ADR-0036; it replaced the separate `services/publishing` module and `publishing-worker` of ADR-0035). ADR-0009 and ADR-0025 say why publishing is the one Temporal workflow.

## What's here

- **`contract.go`**: `WorkflowName`, `TaskQueue` (the one queue, `course-publish`), the activity names (`ActivityValidateMetadata` ... `ActivityMarkPublishFailed`, in graph order from `ActivityNames()`), `FailureType`, and the DTOs `PublishWorkflowInput` and `PublishOutline`. Plain Go, no Temporal import.
- **`workflow.go`**: `PublishCourseWorkflow`. Activity graph: `ValidateMetadata`, then `VerifyAssets` and `ComputeMetadata` in parallel, `BuildOutline`, then `IndexSearch` and `WarmCache` in parallel, `PromoteAndPublish` last. Any final failure runs `MarkPublishFailed` through the activity and returns the original error; nothing is compensated because nothing before `PromoteAndPublish` touches the live version. The reason recorded is bounded and fixed-vocabulary (`safeReason`), never raw error text (S-08).
- **`register.go`**: `Register` registers the workflow under `WorkflowName`, the same string `course.Service.Publish` passes to `ExecuteWorkflow`.

The workflow calls every activity BY NAME and imports no database, Redis or service code; the activities run in the same process (`course-worker`) and reach the data through `course.Service`. Unlike ADR-0035's layout, no Go module boundary enforces that: it holds by what the package imports (`go.temporal.io/sdk`, `uuid`), and `imports_test.go` fails if a service or data-access package appears in its dependencies.

## The one queue

Workflow and activities run on one task queue, `TEMPORAL_TASK_QUEUE` (default `course-publish`, `publishflow.TaskQueue`). `course-api` starts the workflow on it; `course-worker` polls it. Activities are scheduled without a task queue of their own, so they inherit the workflow's. `TEMPORAL_ACTIVITY_QUEUE`, `PublishWorkflowInput.ActivityQueue` and `Service.WithActivityQueue` no longer exist; an old input that still carries an `ActivityQueue` field decodes fine (unknown JSON field).

## Wire format: do not rename

Workflow and activity names and the JSON field names of `PublishWorkflowInput` and `PublishOutline` are stored in Temporal history. Workflows already running replay against this code. Renaming a workflow or activity name, the queue default, or a JSON field, or reordering or adding a step, breaks workflows in flight (a nondeterminism error or an unknown activity). Changing the graph needs a versioning plan (`workflow.GetVersion` or a new workflow name) and a drain. Folding the worker (ADR-0036) changed the queue name, so workflows started on the old `publish-workflows` queue before the change are not picked up by the new worker; drain or terminate them first.

## Determinism

The workflow function reads no clock, random source, environment or network, starts no goroutine and iterates no map; everything goes through the `workflow` package. Keep it so.

## Tests

`cd services/course && go test -race ./publishflow/`: no Docker. Workflow behaviour under Temporal's test environment with activities registered by name (`workflow_test.go`), fault injection (`faults_test.go`: flapping, permanent failure and lost-ack retries against each retry policy), the replayer over a built history (`replay_test.go`), the contract values and JSON compatibility (`contract_test.go`).

Not verified here: the workflow against a live Temporal server with the real activities. The container E2E scenarios cover that (E01 publish, E12 `TestE2E_E12_PublishUnderFault` in `test/e2e/scenarios_publish_e2e_test.go`); see `test/README.md` and the acceptance matrix for whether they have been run since the fold. The replay history is built by the test, not recorded from a server.
