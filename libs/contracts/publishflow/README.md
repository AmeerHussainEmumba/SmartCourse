# libs/contracts/publishflow

The contract of the publish flows, shared by the orchestrator and the services that start them: workflow names, workflow ids and id helpers, activity names, input and result types, and the internal-API paths and bodies (`contract.go`, `internal.go`). `imports_test.go` keeps this package free of database and service imports.

The workflow functions themselves live in [`services/orchestrator/workflows/publish`](../../../services/orchestrator/workflows/publish/README.md), with the only process that runs them. Never rename a name, id or JSON field here without a versioning plan: running workflows replay against them.
