# libs/contracts/identityflow

The contract of the identity flows, shared by the orchestrator and the services that start them: workflow names, workflow ids and id helpers, activity names, input and result types, and the internal-API paths and bodies (`contract.go`, `internal.go`). `imports_test.go` keeps this package free of database and service imports.

`RoleChangeMemoTarget` (`target_user_id`) is the memo key of a `role-change-<request id>` run. identity-api's status read, `GET /admin/users/{id}/role-changes/{requestId}`, looks the run up and answers only when the memo names that user (ADR-0048). Ids only, never personal data.

The workflow functions themselves live in [`core/orchestrator/workflows/identity`](../../../core/orchestrator/workflows/identity/README.md), with the only process that runs them. Never rename a name, id or JSON field here without a versioning plan: running workflows replay against them.
