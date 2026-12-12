# libs/contracts

The workflow and contract packages the orchestrator and the services share (ADR-0039): `courseflow`, `publishflow` and `identityflow` (workflow functions, names, DTOs, id helpers, replay tests and an import guard each), plus the request/response types and paths of the publish flow's internal API (`publishflow/internal.go`). They moved here from the service modules so a worker module can host a workflow without importing a service. Nothing here touches a database or imports service code.
