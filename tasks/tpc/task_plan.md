# TPC program — roadmap and status

Branch `tpc-migration` in `~/repos/fork/cassandra`. Every TPC experiment lives under this folder; this file is the
single place for "where are we and what's next". Per-experiment detail stays in each subfolder.

## Goal (DECISION D8, 2026-11-08 — `planning/phase-3-execution-model/design-target.md` §11)
Asynchronous, run-to-completion request execution on the arrival thread, suspending at blocking points. Data
ownership (shard-owned data, pinned shards) and shard-aware clients are optional layers that must each earn their
place by measurement. PoC first, on the fork, before any CEP (`planning/phase-4-poc/poc-criteria.md`).

## Roadmap (`planning/phase-3-execution-model/increments.md` "Re-targeted order")
- [x] Evidence gate: read data ownership → STOP; hop elimination wins (`cloud-locality-gate/`, `seda-inline-reads/`)
- [x] Write path under load: routing beats off, but 24 memtable shards (config only) matches it
      (`cloud-locality-gate/` §Phase 7, `write-routing-hardening/`)
- [x] Inline reads generalise to RF=3 LOCAL_ONE (`inline-reads-rf3/`)
- [x] **R1** — async coordinator for reads, committed `128a353692`; gate passed at QUORUM (`i3-read-chain/` §7)
- [x] R1 config control (`i3-read-chain/` §8): pool not the cap; R1 gain is latency under load + CPU below knee, capacity +14–17%
- [x] Independent state-of-program assessment vs DSE 6 / ANCS'19 (`state-assessment/`): not yet TPC; handoff wins rig-bound; R1 write-up overstates capacity (rate = offered)
- [~] Core scaling 8→32 vCPU (`core-scaling/`): STOPPED 2026-12-01 before a verdict — connection-count confound
      found (fixed total connections needed); low-point SEDA grid valid. Rerun needs a re-frozen design — gates R2
- [ ] **R2** — suspendable local read (chunk-cache miss → continuation, small I/O pool now, io_uring later)
- [ ] **R3** — run-to-completion on the arrival thread for anything not suspended (generalise `cql_inline_reads`)
- [ ] **R4** *(conditional)* — data ownership / shard-aware client, only if it adds to R3

## Next action
User stopped the core-scaling experiment (2026-12-01) after the connection-count confound. Results and the rerun
requirements: `core-scaling/findings.md` §Outcome. Decide whether to re-freeze a rerun (fixed total connections,
lower-variance capacity rule) or proceed to R2 without it. Nothing is running on Hetzner.

## Standing rules
Lessons: `../lessons.md`. Rig: `~/repos/agent-common/rig/cloud.md`. Each rig's `deploy.sh` finds the Cassandra tree
as the nearest ancestor holding `build.xml` (set `REPO` when the rig runs outside it, e.g. from agent-common).
