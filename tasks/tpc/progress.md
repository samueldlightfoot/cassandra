# TPC program — log

Program-level events only; per-experiment logs live in each subfolder's progress.md.

- 2026-11-08 — D8 re-target: run-to-completion on the arrival thread; R1→R4 order (`planning/`).
- 2026-11-09 — write path closed: routing pays, but 24 memtable shards match it.
- 2026-11-11 — inline reads hold at RF=3 → R1.
- 2026-11-13 — R1 committed (`128a353692`, `03440cb841`); gate passed at QUORUM.
- 2026-11-29 — folders consolidated under `tasks/cassandra/tpc/` (was six siblings: tpc-migration-planning →
  `planning/`, tpc-cloud-locality-gate → `cloud-locality-gate/`, seda-inline-read-fastpath → `seda-inline-reads/`,
  plus inline-reads-rf3, write-routing-hardening, i3-read-chain). References in runbooks, lessons and memory
  rewritten; stale cloud-gate NEXT-SESSION.md removed (superseded by task_plan.md "Next action").
- 2026-11-29 — R1 request-pool size control launched (orchestrator, 10:00Z).
