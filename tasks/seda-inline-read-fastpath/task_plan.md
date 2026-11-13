# Plan — Inline read fast path (SEDA optimisation, independent of thread-per-core)

> **2026-11-08 re-targeting:** the program now targets option C (async read path → run-to-completion on the
> arrival thread) as its main track — `tpc-migration-planning/phase-3-execution-model/design-target.md` §11 (D8) and
> `increments.md` "Re-targeted order" (R1–R4). This task keeps the evidence and the eligibility analysis; option A
> remains only a possible interim step.

**Goal.** Turn the measured hop-elimination win (findings.md: −16–29% CPU/read, −36–49% p99 at 50–95% of
capacity) into a design that is safe in production: run a read on the event loop only when it cannot block.

## Phase 1 — Characterise eligibility (no code)
- [ ] Define the "cannot block" predicate for option A (findings §Design options): local replica, CL ONE/LOCAL_ONE,
      no remote contact, data in memtable / row cache / cached chunks, auth cached, denylist off.
- [ ] Estimate what share of real read traffic would qualify (typical RF=3 + LOCAL_QUORUM clusters may qualify
      rarely — this decides whether option A is worth it or C is required).

## Phase 2 — Broader validation of the mechanism
- [ ] Repeat the A/B on bare metal (rule out VM wake-up cost inflation).
- [ ] Unconfined many-core node with default pool sizes; realistic connection counts.
- [ ] Disk-backed dataset with partial chunk-cache hit rate (inline only the hits).
- [ ] Fairness check: per-connection latency when one connection is hot.

## Phase 3 — Design + prototype (option A first)
- [ ] Cache-hit-aware predicate with conservative fallback; per-loop inline budget.
- [ ] dtests at RF=3 (inline must decline any read needing a remote replica).
- [ ] A/B on the Phase 2 matrix.

## Review
(fill on completion)
