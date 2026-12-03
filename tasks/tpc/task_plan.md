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
- [x] Core scaling 8→32 vCPU (`core-scaling/`): STOPPED BY USER 2026-12-03, no verdict, ≈ €71 total. Rev 4 runs q1–q4
      each stopped pre-verdict (search bug, unscaled baseline, host type, pilot noise). q4: capacity by a 50 ms p99
      cap resolves only ±4% on Hetzner cloud (single-window p99 scatters 2–6× at one rate); throughput never fell short.
- [~] Client latency gap (`client-latency-gap/`, 2026-12-02, ≈ €9.3 over 4 launches): not the client; below saturation
      256 vs 64 conns add ≈ 3.5 ms p99 at 220k. Median: ≈ ⅓ server socket path, the rest between the hosts' NICs
      (packets per read +50%). Inline reads do not remove it (c64 p99 −45% though). Cassandra-free network test parked (built, not run)
- [ ] **R2** — suspendable local read (chunk-cache miss → continuation, small I/O pool now, io_uring later)
- [ ] **R3** — run-to-completion on the arrival thread for anything not suspended (generalise `cql_inline_reads`)
- [ ] **R4** *(conditional)* — data ownership / shard-aware client, only if it adds to R3

## Next action
Core-scaling work STOPPED by the user on 2026-12-03 ("this is not working"), after four rev-4 launches with no verdict
(`core-scaling/findings.md` §Run q1–q4). Untested ideas, not approved: closed-loop max throughput instead of a p99
edge (≈ €10/run on cloud); a dedicated AX162 (≈ €300/run incl. setup) only if trunk repeats still disagree > 3%.
Next step is the user's call. Nothing is running on Hetzner; no crons; local Docker empty.

## Standing rules
Lessons: `../lessons.md`. Rig: `~/repos/agent-common/rig/cloud.md`. Each rig's `deploy.sh` finds the Cassandra tree
as the nearest ancestor holding `build.xml` (set `REPO` when the rig runs outside it, e.g. from agent-common).
