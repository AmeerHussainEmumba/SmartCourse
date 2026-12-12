package courseflow

// The course service's internal routes for the request-driven flows (ADR-0039).
// The orchestrator calls them with the flow's own input DTO as the JSON body and
// reads an eventflow.Outcome back: the step's result for the caller waiting on the
// workflow, and the events it described. A refusal ("course full", "already
// enrolled") is the response's 4xx status and code, which the orchestrator turns
// into the same non-retryable rejection the workflows return today.
//
// The paths are wire format between two deployments: never rename one without
// serving both for a release.
const (
	PathEnroll           = "/internal/v1/course/enroll"
	PathWithdraw         = "/internal/v1/course/withdraw"
	PathCompleteLesson   = "/internal/v1/course/complete-lesson"
	PathArchiveCourse    = "/internal/v1/course/archive"
	PathIssueCertificate = "/internal/v1/course/issue-certificate"
)
