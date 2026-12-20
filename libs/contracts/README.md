# libs/contracts

The contract packages the orchestrator and the services share (ADR-0039): `courseflow`, `publishflow`, `identityflow` and `statsflow` (the twice-daily stats check, ADR-0043) hold each flow's names, workflow ids and id helpers, activity names, input and result types, internal-API paths, and an import guard. The workflow functions themselves live with the only process that runs them, in `core/orchestrator/workflows/` (moved there on 2026-12-17 so `contracts` holds contracts only). Nothing here touches a database or imports service code.
