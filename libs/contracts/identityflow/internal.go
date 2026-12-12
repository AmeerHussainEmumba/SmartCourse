package identityflow

// The identity service's internal routes for its workflows (ADR-0039). The
// orchestrator calls them with the flow's own input DTO as the JSON body and reads
// an eventflow.Outcome back (SetTokenVersion answers Empty): the step's result for
// the caller waiting on the workflow, and the events it described. A refusal
// (unknown user, the last-admin guard) is the response's 4xx status and code, which
// the orchestrator turns into the same non-retryable rejection the workflows return
// today.
//
// The paths are wire format between two deployments: never rename one without
// serving both for a release.
const (
	PathActivateUser      = "/internal/v1/identity/activate-user"
	PathChangeRole        = "/internal/v1/identity/change-role"
	PathUpdateProfile     = "/internal/v1/identity/update-profile"
	PathSetSessionVersion = "/internal/v1/identity/set-token-version"
)

// Empty is the body of a step with nothing to return.
type Empty struct{}
