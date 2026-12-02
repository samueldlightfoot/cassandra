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
- [~] Client latency gap (`client-latency-gap/`, 2026-12-02, ≈ €9.3 over 4 launches): not the client; below saturation
      256 vs 64 conns add ≈ 3.5 ms p99 at 220k. Median: ≈ ⅓ server socket path, the rest between the hosts' NICs
      (packets per read +50%). Inline reads do not remove it (c64 p99 −45% though). Open: Cassandra-free network test
- [ ] **R2** — suspendable local read (chunk-cache miss → continuation, small I/O pool now, io_uring later)
- [ ] **R3** — run-to-completion on the arrival thread for anything not suspended (generalise `cql_inline_reads`)
- [ ] **R4** *(conditional)* — data ownership / shard-aware client, only if it adds to R3

## Next action
User stopped the core-scaling experiment (2026-12-01) after the connection-count confound. Results and the rerun
requirements: `core-scaling/findings.md` §Outcome. Client latency gap (2026-12-02): the connection cost is mostly packet-rate time outside Cassandra; TPC's arrival-thread
execution does not reach it (`client-latency-gap/` §Run cl3b). Next: a Cassandra-free network test (net1) to split the
platform from the server's send/receive path, then re-freeze core scaling with fixed connections. Paid runs follow
`~/repos/agent-common/rig/cloud.md` §Cost discipline. Nothing is running on Hetzner.

## Standing rules
Lessons: `../lessons.md`. Rig: `~/repos/agent-common/rig/cloud.md`. Each rig's `deploy.sh` finds the Cassandra tree
as the nearest ancestor holding `build.xml` (set `REPO` when the rig runs outside it, e.g. from agent-common).
