# Plans index

> **Historical.** Every plan here predates the orchestrator (ADR-0039) and the schema redesign (ADR-0040 to ADR-0047), so none of them describes the current system, including those marked current or implemented below; for that, read the RFC, the ADRs and the module READMEs.

## Purpose

List every document in `docs/plans/` with its type, date and status, so a reader can tell which ones describe the project today and which are records of earlier work.

## Objectives

- Say what each plan is and whether it is current.
- Show which plan replaced or extended which.

## Scope

Applies to the files in this folder. It is for anyone who needs to find the right plan: engineers, reviewers and the supervisor. Each entry is one line; the files themselves hold the detail.

## Reading rule

Most of these files are kept as written when they were current, with a dated note at the top where the code has since changed. Where a plan and the code differ, the code wins. For the state of Week 3 today, read the two documents marked **current**.

| File | Type | Date | Status | Relationship |
|---|---|---|---|---|
| `week-3-final-assessment.md` | Assessment | 2026-11-29 | **Current**: the rating of the project against the baseline, from the matrix | Re-rates what `module-split-assessment.md` rated on 2026-11-17 |
| `week-3-acceptance-matrix.md` | Evidence table | 2026-11-18, updated 2026-11-29 | **Current**: one row per requirement, with status and evidence | Source of every count in the final assessment |
| `microservices-split.md` | Design and work plan | 2026-11-25 | Implemented | Replaces the shared-worker design in `module-split.md` and `week-3.md`; decisions in ADR-0033 to ADR-0035 |
| `week-3.md` | Plan and progress log | 2026-11-18 | Executed; kept as written | Its Week 3 scope is what the matrix tracks |
| `week-3-findings-behaviour.md` | Findings register | 2026-11-25 | Findings fixed; kept as written | Adversarial pass on behaviour and concurrency |
| `week-3-findings-security.md` | Findings register | 2026-11-25 | Findings fixed; kept as written | Adversarial pass on security |
| `week-3-rework-analysis.md` | Analysis | 2026-11-26 | Figures are approximate | What the microservices split cost the Week 3 build |
| `module-split.md` | Plan | 2026-11-16 | Implemented (its Phase 0, supervisor alignment, was still open when it was written); kept as the record of the module split | Partly superseded by `microservices-split.md` |
| `module-split-assessment.md` | Assessment | 2026-11-17 | Point-in-time record; kept as written | Not replaced: the final assessment sits beside it |
| `module-split-findings.md` | Findings register | 2026-11-17 | All 36 findings fixed; kept as written | First adversarial pass |
