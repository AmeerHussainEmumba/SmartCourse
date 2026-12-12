# Changelog — libs/contracts

## [Unreleased]

- New module: `courseflow`, `publishflow` and `identityflow` moved from `services/course` and `services/identity` (ADR-0039). `publishflow` gains the internal API types and paths (`internal.go`); its default task queue is `publish-flows`.
