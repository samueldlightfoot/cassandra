# Plan — Cloud read-locality gate

**Goal.** Decide, cheaply, whether thread-per-core read *locality* can pay at all on hardware we can rent,
BEFORE building the expensive design (ingress-route the whole read on an async read path).

**Context.** Read-path sharding Variant A was a net regression on the 6-core shared-L3 bare-metal rig
(`tpc-migration-planning/phase-4-poc/increments/tpc-read-sharding/result.md`). That rig is gone; all
benching is now Hetzner Cloud (`~/repos/agent-common/rig/cloud.md`). Hourly dedicated boxes up to 48 vCPU
make the "big box" a rental, not a capital decision. Fable's critique: as built, routing has **no data
affinity** (shard = memtable boundary, data = sstables behind a global cache, shard threads unpinned), so
any box would measure nothing. This gate supplies the affinity, then measures it.

## Phase 0 — Topology probe (go/no-go, ~€1)
- [x] Provision `ccx53` (32 vCPU) in `hel1`; record `lscpu`, `lscpu -e`, `numactl -H`,
      `/sys/devices/system/cpu/cpu*/cache/index3/shared_cpu_list`, CPU model, `steal%` (mpstat 30s).
- [x] ~~Same for `ccx63`~~ (not needed) (48 vCPU) if `ccx53` shows one L3.
- [x] Delete immediately. **PASS: 4 measured L3 groups (findings.md).**
- **Pass:** guest exposes >1 L3 domain whose vCPU sets are stable (a vCPU→L3 map we can pin to).
- **Fail:** one flat L3 (or hypervisor hides it) → locality is unmeasurable on Hetzner Cloud. STOP; report.
  (Options then: Hetzner dedicated AX box with a multi-CCD EPYC — capital/monthly, user decision.)

## Phase 1 — Cloud bench environment + trunk re-baseline
- [x] Provisioning script (`provision.sh`): private net `tpc-net`, Cassandra node (`ccx53`, size from
      Phase 0) + loadgen (`ccx43`), `hel1`, cloud-init (JDK 17, sysstat, linux-tools, sysctl from
      `provisioning.md` §5). Ship a Mac-built jar (`ant jar`, verify class in jar). Single local disk →
      commitlog shares the data device; acceptable for a read-only test, disclosed.
- [x] Update `cloud.md`: bare-metal rig is gone (drop the "rig in hel1"/firewall notes); Cassandra node is
      now a cloud instance; add the verified provisioning flow.
- [x] Trunk-flags-off read knee sweep (`results/base-off-500k`; ceiling >300k unattributed) (concurrency × rate), loadgen + cass `pidstat`, so the A/B
      operating points are relative to a MEASURED ceiling (lessons.md 2026-07-16).
- [x] Teardown after each session (2026-11-08 done).

## Phase 2 — Give routing data affinity (code, behind flags)
- [x] **Pin shard threads** (code + unit tests; Linux verification pending): shard *i* → vCPU set of one L3 domain (or one vCPU), new flag, default off.
      Needs a hook for thread (re)creation — `SequentialExecutorPlus` may replace workers.
- [x] **Memtable-resident read workload** (sweep.sh fill: K=500k → 95 MB, 0 sstables): dataset sized to stay in the memtable (no flush; large
      `memtable_heap_space`), so the shard that owns a key's memtable range also owns its data.
- [ ] `ShardRoutedLocalReadTest` still green; flags-off byte-identical to trunk.

## Phase 3 — Gate A/B (pre-registered)
Same jar, interleaved: OFF (`Stage.READ`) vs ON (routed + pinned), light / near-knee / overload.
Collect per-read (`perf stat -p <cass pid>` over the measure window): cycles, instructions, context-switches,
and Zen3 demand-fill sources `ls_dmnd_fills_from_sys.{int_cache,ext_cache_local,mem_io_local}` (LLC-load-misses
is not exposed in the guest — findings §PMU); HDR read latency; client errors.
Dataset sweep, because the win is predicted only in a window: K small enough that one group's share fits its L3
but the whole set does not fit one L3 (e.g. 500k ≈ 95 MB data); plus a below-window (fits one L3) and an
above-window (≫ all L3s) control.

| Outcome | Reading | Next |
|---|---|---|
| ON cross-CCX fills/read (`ext_cache_local`) **not lower** | Locality has no income even under ideal affinity | **End the read-locality pivot.** Don't build whole-read ingress. |
| cross-CCX fills/read lower, latency/throughput **better** | Locality pays despite two handoffs | Design whole-read ingress (async read path) — strong case |
| cross-CCX fills/read lower, latency **worse** | Locality real, handoff cost dominates | Whole-read ingress (one handoff) is the right fix — scope it |

The decision rides on the **mechanism metric** (cross-CCX fills/read), not latency alone: Variant A's two
handoffs can mask a real locality gain, so a latency loss by itself would be ambiguous.

## Phase 4 — Whole read on one chiplet (option B, user-approved 2026-11-08)
Phase 3 (partial) showed Variant A's two handoffs swamp any locality: pinned routing had 2.4–2.7× MORE
cross-chiplet fills/read than routing-off. Model the fix on Seastar: the request's whole path runs on the core
that owns the data (shard-aware drivers make that zero-hop; otherwise one explicit hop).
- [x] **Ingress read routing:** route a prepared single-partition SELECT to the owning shard at the native
      transport (extend the write-path `CqlShardRouter`), so decode→coordinate→local read→encode runs on the
      shard thread. Experiment scope: RF=1 / local-only reads (sync read path would block the shard on remote
      replicas — not shippable at RF=3; say so). New flag, default off; never throws on the netty loop.
- [~] ~~**Pin netty event loops per chiplet group**~~ (dropped: without a shard-aware client a connection's loop and a key's shard are unrelated, so it cannot co-locate them) (same `shard_cpu_groups` source), so frame decode and response
      flush stay on the shard's chiplet.
- [x] Unit/dtest: routed reads correct; flags-off unchanged (CqlIngressReadRoutingTest, ShardRoutedLocalReadTest PASS).
- [x] A/B (same jar, interleaved 2 rounds): off / Variant A pinned / whole-read pinned, K=500k, 100k+200k (`ab4`); controls K=100k, 2M (`ctl`).
- [x] Decide on cross-chiplet fills/read vs off (Phase 3 table) → **row 1: STOP** (findings §VERDICT). If it moves but a hop remains, step 3 =
      shard-aware loadgen (connection per group, client routes by token).

## Phase 5 — Hop elimination (user-approved 2026-11-08 night)
Hypothesis (separate from locality): the per-read cost Cassandra can remove is the thread handoffs, not data
placement. Test Seastar's execution model without its client: run a routable read to completion on the netty
event loop that decoded it (no NTR handoff, local read inline, flush queued on the same loop).
- [ ] Flag `cassandra.tpc.cql_inline_reads` (default off, independent of shard routing); shares the RF=1/CL ONE
      single-partition read predicate with CqlShardRouter; the loop never throws; local read inline on the loop.
- [ ] dtest: inline reads correct + counted; non-routable shapes not inlined.
- [ ] A/B off vs inline (off/inline/inline/off), K=500k, 100k+200k, `--max-connections 32` in every arm (inline
      parallelism = connections, one loop each). Counters prove inline fired.
- **Decision (pre-registered):** inline beats off on cycles/read AND p99 at both rates in both rounds → hop
  elimination is a real lever; scope the production design (async read path, connection ownership, shard-aware
  client). Otherwise → TPC's execution model gives no read win inside today's Cassandra; write the program
  conclusion (remaining wins depend on async I/O / memory-model changes, a much bigger bet).

## Phase 6 — Paper conditions: loaded + IRQ-managed (after Phase 5's light-load A/B)
Why: every result so far is at ~20% CPU (loadgen ceiling ~300k vs 32 vCPU), unmanaged IRQs and oversubscribed
threads — the paper's TPC-loses regime (findings §Against the paper).
- [ ] Confine Cassandra with `taskset` to one measured L3 group (16 vCPU) so the ~300k loadgen can saturate it;
      the JVM sizes pools/shards from the mask. Record availableProcessors.
- [ ] Paper IRQ config: irqbalance off, virtio-net IRQs pinned to vCPUs outside Cassandra's set; record
      `/proc/interrupts` + irqbalance state per cell.
- [ ] Knee sweep (off) to find the confined ceiling; then off vs inline at ~50% / ~80% / ~95% of knee, 2 rounds.
- **Decision:** inline beats off on p99 at ≥80% of knee in both rounds → hop elimination pays under load (scope
  the production design). Otherwise → no TPC read win in today's Cassandra even under the paper's conditions.
- [x] Loaded off vs inline (`p6b`) → **inline wins** (CPU/read −16…−29%, p99 −36…−49%, capacity +3–4%).
- [x] Locality under load (`p7`) → **STOP**: whole worse than off at every rate, collapses ≥200k; inline replicates (findings §p7): Cassandra on 6 vCPUs split 3+3 across two measured L3 groups; shards pinned
      3+3 (positional `shard_cpu_groups`); arms off / whole / inline, order off,whole,inline,inline,whole,off;
      125k/200k/240k + 2×200k capacity. **Decision (pre-registered):** whole beats off on JVM CPU/read AND p99 at
      200k and 240k in both rounds → locality pays under load; whole beats inline as well → locality adds to hop
      elimination. Otherwise the data-placement line is closed under load too.

## Phase 7 — Writes under load (the paper's headline case: up to 71% lower update tail) — DONE 2026-11-09: MET (findings §Phase 7 `p8`)
Why: the paper's biggest win is updates (contention removal); our write tests (July) ran at ~5% CPU and never
saturated. Confinement now lets the loadgen saturate Cassandra.
- Same rig conditions as Phase 6 (6 vCPUs in one L3 group, NIC IRQs on another chiplet, 8 connections, JVM CPU from
  /proc, parquet latency). Write-only (readrate 0), K=500k RF=1, periodic commitlog (routing requires it).
- Arms: `off` (SEDA), `wroute` (write shard routing + ingress coordinate-on-owner, unpinned), `wpin` (wroute + one
  shard pinned per CPU). Order off,wroute,wpin,wpin,wroute,off; rates from a write knee probe (~50/80/95%) + 2-process
  capacity point.
- Captured per step: memtable `Contended`/`Uncontended`/`Misrouted` puts (the mechanism), per-shard completed
  tasks (skew), CqlIngressRouted (path fired), JVM CPU µs/write, p50/p99/p999, delivered.
- **Decision (pre-registered):** a routed arm beats `off` on p99 at ≥80% of knee AND on capacity, both rounds →
  TPC write routing pays under load. Contended puts → ~0 in routed arms is the mechanism check; if contention is
  already ~0 in `off`, there is nothing for TPC to remove on this workload and a null result is expected.

## Out of scope
- Re-measuring Variant A's 128-read queue cap / the old `perf stat` handoff experiment (design abandoned).
- `DroppableRunnable` silent expiry-drop — real general bug; file upstream separately.

## Review (2026-11-08)
**Verdict: STOP the read-locality pivot** (pre-registered row 1, hop-matched, 2 rounds, 3 dataset sizes).
Whole-read-on-owner vs baseline: +10–15% cross-chiplet fills, +4–8% cycles, p99 +0.5–1 ms, flat across 19→380 MB.
Real finding: hops dominate (Variant A's two handoffs ≈ 2× cycles). Open, untested: hop elimination (Seastar-style
connection-owned execution) as a separate lever.
Harness defects caught along the way (all fixed, see progress/lessons): stress ramp, client warm-up, perf -p
overhead, stale-output skip, stop/start port race, reserved `GROUPS` var, RF=3 default keyspace, stalled scp,
silent failed teardown, label collisions, c2c noise. Guest DRAM fill counter is non-functional.
