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
- [ ] R1 config control — sync with `native_transport_max_threads` 512/1024 (`i3-read-chain/` task_plan
      "Config control"; run 2026-11-29)
- [ ] Independent state-of-program assessment vs expected TPC gains (DSE 6 comparison)
- [ ] **R2** — suspendable local read (chunk-cache miss → continuation, small I/O pool now, io_uring later)
- [ ] **R3** — run-to-completion on the arrival thread for anything not suspended (generalise `cql_inline_reads`)
- [ ] **R4** *(conditional)* — data ownership / shard-aware client, only if it adds to R3

## Next action
Finish the R1 config control and record its verdict in `i3-read-chain/findings.md` §8; then the assessment;
then plan R2.

## Standing rules
Lessons: `../lessons.md`. Rig: `~/repos/agent-common/rig/cloud.md`. Each rig's `deploy.sh` finds the Cassandra tree
as the nearest ancestor holding `build.xml` (set `REPO` when the rig runs outside it, e.g. from agent-common).
