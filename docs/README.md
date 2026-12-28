# docs/

**New here? Start at [`for-the-devs/GETTING_STARTED.md`](for-the-devs/GETTING_STARTED.md), not this index.** It's the onboarding path — laptop setup, how to run things, the architecture in brief, and what to read next. Everything below is the reference material it points into.

## Layout

| Folder | What's in it | Edited how |
|---|---|---|
| [`baseline/`](baseline/) | The original commissioning brief and execution guidelines EduCorp/the assignment gave us. **Frozen.** | Never edited — this project is judged against it as-is |
| [`prd/`](prd/) | The product requirements: use cases, functional/non-functional requirements, traceability | Living — revised as scope is clarified |
| [`rfc/`](rfc/) | The architecture: `smartcourse-rfc.md` (the design, in full) and `differences-from-requirements.md` (every place the design adds to or reinterprets the frozen baseline, and why) | Living |
| [`adr/`](adr/) | Every individual architecture decision, recorded as a point-in-time event with its context intact — including decisions that were later reconsidered | Append-only — a reversed decision gets a new entry marked `Superseded`, the old one is never deleted |
| [`plans/`](plans/) (start with its [index](plans/README.md)) | **Historical.** The plans for earlier multi-step changes (e.g. `module-split.md`: per-service and per-library Go modules; `microservices-split.md`: the split into independent services, whose per-service outbox ADR-0037 later removed), with their progress logs. They predate the orchestrator (ADR-0039) and the schema redesign (ADR-0040 to ADR-0047) and do not describe the current system | Kept as written, with dated notes |
| [`guides/`](guides/) | How-to references: `local-stack.md` (the compose stack, ports, roles), `testing.md` (what's tested, why, how to run it), `versioning.md` | Living |
| [`for-the-devs/`](for-the-devs/) | Onboarding — the thing to read before any of the above | Living |

## How these relate to each other

`baseline/` is what we're judged against. `prd/` and `rfc/` describe, respectively, *what* we're building and *how* — both derived from and consistent with `baseline/`, elaborating it without contradicting it. `differences-from-requirements.md` is the honesty mechanism: anywhere the design adds something the baseline didn't ask for, or reads an ambiguous section a particular way, that choice is logged there with its reasoning, rather than silently blended in as if the baseline had said it all along. `adr/` is the *history* of how the RFC got to look the way it does — the RFC describes the system as it stands today, the ADRs describe how it came to stand that way and what else was considered.

If you're trying to understand *why* something is built a certain way: check the relevant module's own README first (e.g. `core/course/README.md`), then the ADR it links to, then the RFC section for full context.

**Currency note.** The RFC was revised on 2026-11-29 for the service split (ADR-0033 to ADR-0035), and since for the removal of the outbox (ADR-0037), the orchestrator (ADR-0039) and the schema redesign (ADR-0040 to ADR-0047; see the revision notes at the top of the RFC), and on 2026-12-28 for the 202 contract (ADR-0048: every call that starts a workflow answers 202 with a `Location`; status reads answer 200). Where it still describes a shared worker, the `platform` schema, an outbox or an in-process transport, that text is a dated *Superseded* note or a historical record, and the ADRs carry the reasoning. The ADR index marks which older decisions are superseded in part.
