# Progress — Cloud read-locality gate

## 2026-11-08 — Kickoff
- Resumed on `tpc-migration` (tip `e3e5d29cba`). Bare-metal rig `157.180.98.112` decommissioned; bench is
  Hetzner Cloud only. Plan written; user approved start.
- Note: `tpc-read-sharding/progress.md` "PHASE HANDOFF → Phase 3" + its start prompt predate the A/B and are stale.

## 2026-11-08 — Phase 0 (partial)
- ccx53 create refused: dedicated-core quota. Probed ccx43 instead (`tpc-probe-43`, ~5 min, deleted;
  `hcloud server list` empty after). Result: single 32 MiB L3, 1 NUMA → ccx43 can't host the gate.
- BLOCKED: need dedicated-core limit raised (≥48 for ccx53+ccx43, ≥64 for ccx63+ccx43) before probing
  ccx53/63 for multiple L3 domains.

## 2026-11-08 — Phase 0 DONE (PASS)
- User raised dedicated limit to 32. ccx53 probe (`tpc-probe-53`, ~15 min, deleted): declared 1 L3, measured
  4 L3 groups of 8 vCPUs, stable across reboot. Tooling: `c2c.c` + `blocks.py`; data in `data/`.
- Next blocker: Phase 1 needs ccx53 (cass) + ccx43 (loadgen) = 48 dedicated vCPU > 32 limit.

## 2026-11-08 — Phase 1 rig up; Phase 2a pinning written
- Limit raised to 48. `rig/provision.sh` → `tpc-cass` ccx53 (2.29.137.175 / 10.0.0.3), `tpc-loadgen` ccx43
  (65.109.7.100 / 10.0.0.2), private net `tpc-net`. `rig/deploy.sh` ships Mac-built tree (+pylib for cqlsh) + stress
  jar; `rig/apply-conf.sh`: trie memtable, auto_snapshot off, 24G heap, memtable_heap_space 8GiB, commitlog 32GiB,
  routing flags (all false). `rig/cass.sh start|stop|status|flags`.
- Build hygiene: removed stale `apache-cassandra-6.0-alpha3-SNAPSHOT.jar` + newer trunk jars (lz4-java 1.11.2,
  caffeine 3.2.4, async-profiler 4.5) from lib/ and build/lib/jars (branch pins 1.10.1 / 3.1.8 / 4.2).
- Stress: upstream apache/cassandra-easy-stress main, shadowJar JDK17 (`cassandra-easy-stress-10-all.jar`). Key =
  `<id>.<thread>.<n>`, n < `-p` → dataset = threads × p; reads must reuse the same `--threads`/`-p`.
- `tpc-cass` c2c: groups 0-3/4-15/16-27/28-31 (see findings).
- Baseline sweep `rig/sweep.sh base-off-500k` running (flags off, K=500k, memtable-resident).
- Phase 2a: `cassandra.tpc.shard_cpu_groups` (e.g. `0-3;4-15;16-27;28-31`); executor i pinned to the group
  containing CPU i via JNA `sched_setaffinity(0,…)` on first task per thread (idle shard threads time out and are
  replaced, so per-thread). `ShardExecutorsTest` 10/10 pass; checkstyle clean for touched files (pre-existing
  branch errors in ShardInboundRouter/AbstractWriteResponseHandler/CqlShardRouter/AsyncFuture untouched).

## 2026-11-08 — Baseline (routing off) DONE; rig TORN DOWN (user: pause)
Result `results/base-off-500k/summary.txt` (K=500k partitions, 95 MB, memtable-only, 0 sstables; client latency
from per-request parquet, first 3 s trimmed; counters `perf stat -a` per read):

| offered | delivered | cass cores | p50 / p99 / p999 ms | errors | cycles | instr | int_cache | ext_cache_local | DRAM |
|---|---|---|---|---|---|---|---|---|---|
| 100k | 98.5k | 8.3 | 0.72 / 3.77 / 28.7 | 0 | 156k | 101k | 479 | 122 | 0 |
| 200k | 197k | 8.7 | 0.53 / 1.62 / 13.0 | 0 | 143k | 91k | 392 | 108 | 0 |
| 300k | 297k | 10.1 | 0.56 / 2.72 / 14.2 | 2.5k | 118k | 78k | 281 | 87 | 0 |
| 400k | 396k | 13.3 | 0.69 / 595 / 930 | 32k | 121k | 79k | 252 | 91 | 0 |
| 500k | 483k | 16.2 | 2.39 / 2253 / 2535 | 224k | 123k | 79k | 193 | 88 | 0 |

- Clean operating range ends at ~300k: from 400k the client queues (p99 ~0.6–2.3 s, errors climb) while
  Cassandra uses only 13–16 of 32 vCPU and loadgen mpstat is 56–59% (its HT ceiling?). **Ceiling not yet
  attributed** — suspect the ccx43 loadgen.
- Cross-chiplet fills are real with routing off: ~90–120 `ext_cache_local` per read vs ~200–480 own-CCX fills.
  That is the quantity pinning should cut.
- p999 = Cassandra young GC (see findings §Harness validity).

### Rig state: NOTHING RUNNING. `hcloud server list` and `network list` empty. hosts.txt removed.

# HANDOFF → Phase 3 gate A/B (next session)
1. **Provision + deploy:** `rig/provision.sh` (writes hosts.txt) → `rig/deploy.sh`. Quota is 48 (ccx53+ccx43).
   Cloud-init now installs duckdb on the loadgen. Stress jar = `~/repos/cassandra-easy-stress` branch
   `no-ramp-flag` (UNCOMMITTED patch adding `--no-ramp`; rebuild with `./gradlew shadowJar` JDK17).
   Cassandra jar = this branch's `build/` (includes `shard_cpu_groups`; built 2026-11-08 10:53 from uncommitted
   working tree — see "Uncommitted code" below).
2. **Measure the new box's L3 groups FIRST** (`/root/c2c > c2c.txt && python3 -I blocks.py c2c.txt`); layout
   differs per instance. Convert to the `;`-separated form, e.g. `0-3;4-15;16-27;28-31`.
3. **Attribute the ~300k ceiling** before choosing the near-knee point: run 400k with a second loadgen
   process or check loadgen per-core mpstat; if loadgen-bound, gate points = 100k, 200k, 300k.
4. **Arms (same jar, interleaved, ≥2 rounds):** on the node `/root/arm.sh off|routed|pinned "<groups>"`, then from
   the Mac `rig/sweep.sh <label> 500000 "100000 200000 300000"`. After the first `pinned` sweep, run
   `/root/pinned_check.sh` — every Shard-N must show its group's CPU list (NOT 0-31). Then datasets below/above
   the window (e.g. 100k and 5M partitions) for the controls.
5. Decide per task_plan.md Phase 3 table on `ext_cache_local`/read first, latency second.

### Uncommitted code (branch `tpc-migration`)
- `CassandraRelevantProperties.SHARD_CPU_GROUPS`; `ShardExecutors` (`shardCpus` parse, per-thread `pin`);
  `NativeLibrary.trySetCurrentThreadAffinity` + `sched_setaffinity` in `NativeLibraryWrapper/Linux/Darwin`;
  `ShardExecutorsTest` +5 tests (10/10 pass). Pinning NOT yet verified on Linux.
- Local deletions in `lib/` + `build/lib/jars` (stale trunk jars) — build hygiene only.
- `~/repos/agent-common` edits (ramp gotcha, cloud.md, CLAUDE.md) uncommitted.

## 2026-11-08 afternoon — Session 2: gate A/B RUNNING (user away)
- Rig re-provisioned; layout 0-1;2-9;10-13;14-17;18-23;24-31; pinning verified; stale Accord jars removed;
  cass.sh stop race fixed; >300k ceiling attributed to the loadgen (findings §Session 2).
- A/B `rig/ab.sh 500000 "100000 200000 300000" "<groups>"`, order off/routed/pinned/pinned/routed/off, run from a
  frozen scratchpad copy. Results land in `results/ab-500000-<arm>-r<n>/summary.txt`.
- **Auto-teardown armed:** a background job deletes tpc-cass, tpc-loadgen and tpc-net when the A/B process exits.
  On resume verify with `hcloud server list` (must be empty).
- Early (off-r1 vs routed-r1 @100k): routed UNPINNED doubles cycles/read (156k → 309k) and raises cross-chiplet
  fills 161 → 421/read; p99 1.03 → 1.28 ms. Pinned arm is the real test — pending.

## 2026-11-08 late — A/B PARTIAL; rig DELETED (verified)
- A/B aborted at pinned-r2 200k: Mac DNS outage → ssh failed → 0 reads (abort guard worked).
- **Auto-teardown FAILED silently** during the same outage ("no such host"); its "servers left: 0" check counted
  the error as zero. Found on the next check; deleted manually; `hcloud server list` / `network list` returned
  (successfully) empty. Extra idle time ≈ minutes.
- Result so far → findings §Gate A/B: pinned does NOT reduce cross-chiplet fills below routing-off (2.4–2.7×
  higher); Variant A's handoffs confound it.

# HANDOFF (next session)
1. Decide with the user: (a) finish round 2 (off-r2, routed-r2, pinned-r2) to replicate, ~20 min; and/or
   (b) the discriminating test — keep the read on one chiplet end to end (pin NTR + netty event loops per group, or
   whole-read ingress on the shard), which is what separates "locality can't pay" from "Variant A wastes it".
2. Rig: `provision.sh` → `deploy.sh` → c2c on the NEW instance (layout changes per instance) → `ab.sh`.
   Run ab.sh from a frozen copy (lessons.md). Teardown must verify positively (below).

## 2026-11-08 eve — Phase 4 (whole-read ingress routing) built; A/B attempt 1 aborted
- Code: `cassandra.tpc.cql_ingress_read_routing` (CassandraRelevantProperties); `CqlShardRouter` routes prepared
  single-partition SELECTs (RF=1, CL ONE/LOCAL_ONE; no range/IN/token/index/filtering) — plan cache generalised to
  CQLStatement, WRITES_ENABLED/READS_ENABLED split; `ShardReads.runOnOwner` runs the local read inline on the
  owning shard thread (`AbstractReadExecutor` call site). Counters `CqlIngressReadRouted`,
  `ShardLocalReadOwnerInline`. Pre-existing checkstyle errors in CqlShardRouter fixed (import order, unused import).
- Tests: new dtest `CqlIngressReadRoutingTest` (native protocol, single node) PASS; `ShardRoutedLocalReadTest`
  PASS. New dtest wall time 538 s = driver teardown gap (all queries done in 7 s; 524 s gap before instance
  shutdown) — harness, not a routing stall.
- Workload fix: stress default keyspace is RF=3 → router would route nothing. sweep.sh now DROPs + recreates the
  keyspace with RF=1 per fill and logs the RF; all arms re-measured on RF=1.
- Deploy hung 72 min on a stalled scp (servers billing) → deploy uses rsync --timeout; teardown.sh retries and
  requires a successful empty listing.
- A/B attempt 1 (layout 0-3;4-15;16-27;28-31): off-r1 done (RF=1: ext_cache_local 85/72 per read, p99 2.50/1.64
  ms at 100k/200k), then **pinned arm failed to start**; abort → verified teardown destroyed the logs. Fixes:
  arm.sh drains before stop (no commitlog replay of the fill under the next arm's config; commitlog itself kept —
  it holds cluster metadata), cass.sh start reports START FAILED with log tails, ab.sh saves node logs on abort,
  RUN tag makes result dirs unique (attempt 1 overwrote session-2's off-r1 dir; its numbers are in findings).

## 2026-11-08 night — GATE TERMINAL: STOP. Rig deleted (verified 17:53:04).
- A/B attempt 2 (`ab4`, layout 0-5;6-21;22-31 measured twice after a noisy first c2c): smoke test of all arms
  first (counters exact), then off/pinned/whole/whole/pinned/off, 2 rounds, K=500k → complete.
- Controls (`ctl`, K=100k and K=2M, off/whole/whole/off) → complete. Teardown verified each time.
- Verdict + tables: findings §Gate A/B ab4, §Controls, §VERDICT; task_plan §Review.
- Code state (uncommitted, branch tpc-migration): shard pinning (`shard_cpu_groups`), whole-read ingress routing
  (`cql_ingress_read_routing`, `ShardReads.runOnOwner`), tests. All flags default off. Worth keeping as evidence;
  not a candidate for upstream as-is (RF=1-only read routing).
- Next options for the user (not started): (1) close the read-locality line and write it up; (2) separate
  hypothesis — hop elimination (execute reads on the connection's thread; compare to off) — cheap to test with the
  existing rig.

## 2026-11-08 late night — Phase 5 (hop elimination) built
- `cassandra.tpc.cql_inline_reads` (CQL_INLINE_READS): `Dispatcher.dispatch` runs a routable read's
  RequestProcessor on the event loop (`ShardReads.runInline` marks the thread); `ShardReads.runOnOwner` then runs
  the local read inline (no Stage.READ queue → the loop never waits on another thread). Read predicate factored
  into `CqlShardRouter.resolve` shared by ingress routing and inline reads; counter `CqlInlineReads`.
  Independent of shard routing. Build + checkstyle clean for touched files.
- dtest `CqlInlineReadTest` + re-run of `CqlIngressReadRoutingTest` (refactor regression) running.
- Rig: arm `inline`; sweep `CONNS` (stress --max-connections; inline parallelism = connections) and
  CqlInlineReads in the per-step routing log.

## 2026-11-08 late — Phases 5–6 done; re-targeting written; Phase 7 harness ready
- Phase 5/6 (hop elimination) → inline reads win under load (findings §Phase 6 `p6b`); split out to
  `tasks/seda-inline-read-fastpath/`.
- Program re-targeted: design-target.md §11 (D8) + increments.md "Re-targeted order" (R1–R4).
- Shard pinning is now positional (shard i → group of the i-th listed CPU) so it works under taskset confinement;
  ShardExecutorsTest 11/11.
- Phase 7 (writes) harness: sweep.sh MODE=write (readrate 0, Local write count, parquet op Mutation), memtable
  contention (`memc`), per-shard completed (`shards`), DURABLE=false control; arm.sh `wroute` / `wpin`.
- Next session prompt: NEXT-SESSION.md.

### Frozen-copy launch pattern (never run long jobs from rig/ directly)
```bash
R=~/repos/fork/cassandra/tasks/tpc-cloud-locality-gate/rig
S=<scratchpad>/rigN   # new dir each run; mkdir fails if it exists (no rm -rf on variables — blocked by safety check)
mkdir $S && cp $R/*.sh $R/*.py $R/hosts.txt $S/
sed -i '' 's#^HERE=.*#HERE='"$S"'#' $S/ab.sh $S/sweep.sh
sed -i '' 's#OUT="$HERE/../results/$LABEL"#OUT="'"$R"'/../results/$LABEL"#' $S/sweep.sh
sed -i '' 's#> "$HERE/../results/$LABEL/pinned_check.txt"#> "'"$R"'/../results/$LABEL/pinned_check.txt"#' $S/ab.sh
RUN=<tag> CONNS=8 [MODE=write] [CAP=400000:2] [DURABLE=false] bash $S/ab.sh <K> '<rates>' '<groups>' '<arm order>' > $S/ab.log 2>&1; bash $R/teardown.sh >> $S/ab.log 2>&1
```

## 2026-11-08 21:31 — `p7` done, teardown verified. Session closed.
Read-side data ownership closed under load; inline replicated. Next: NEXT-SESSION.md (Phase 7 writes, then R1).

## 2026-11-09 — Phase 7 (writes under load) started
- `hcloud server list` empty at start. Jar `build/apache-cassandra-7.0-SNAPSHOT.jar` (8 Nov 20:33) newer than every
  modified source; lib jars clean. Provision + deploy launched.
- Rig up (same IPs 2.29.137.175 / 65.109.7.100). Node rebooted once after cloud-init (kernel). Deploy rsync then
  died repeatedly: sshd logged `message authentication code incorrect` = packets corrupted on the Mac→Hetzner path
  (ping clean). Retrying rsync completed it; dry-run itemize confirmed 0 pending files. deploy.sh exits non-zero
  on this, but `provision.sh | tail && deploy.sh | tail` masked it — check deploy's own rc.
- c2c twice: identical, disjoint `0-15;16-31` (two L3 groups). cpuset 22-27, NIC/virtio IRQs → 0-15, irqbalance
  inactive, single-queue NIC. JVM affinity verified 22-27.
- Write knee probe `p8-wknee-off` launched (frozen copy scratchpad/rig-knee).
- Knee probe 1 (`p8-wknee-off`, heap_buffers): delivered caps ~185k (200k offered → p50 1.3 s; 300k → 246k, 83k
  errors) at only 4.2–4.5 of 6 cores. Cause = GC: overwritten memtable data stays live on-heap until flush, Old Gen
  +5 GB/min, young pauses 0.7–1.0 s every ~11 s; p99 at 100k already 26 ms. Contended puts ~14% of puts in `off`
  (mechanism present). An A/B on this config would measure GC. → memtable_allocation_type offheap_objects
  (+8 GiB offheap space), recorded in apply-conf.sh; knee probe 2 (`p8-wknee2-off`) running.
- Knee probe 2 (`p8-wknee2-off`, offheap_objects): Old Gen stable; young pauses 60–80 ms at 100k/150k (the
  0.3–0.9 s pauses appear only once overload builds a backlog). But 150k → p99 462 ms with p99≈p999≈worst-sec =
  a non-draining queue, delivered 148.4k at 4.0/6 cores; 2-process capacity reaches ~6 cores at ~30 µs/write.
  → one write stress process saturates near 150k (reads: ~300k); Cassandra's CPU knee ≈ 200k.
  Fix: sweep.sh `PROCS=N` splits each warm-up + measured step across N processes (latency over the union of their
  parquet files, errors summed). Knee probe 3 (`p8-wknee3-off`, PROCS=2) running.
- Caveat for every `capacity:` line so far: delivered/cores divide by MEAS but the window includes stress JVM
  start-up and backlog drain, so both are overstated (8.6 "cores" on 6 CPUs); µs/op is unaffected.
- Knee probe 3 (`p8-wknee3-off`, PROCS=2): still plateaus ~185k delivered (200k→182.7k, 240k→187.6k) at 4.1–4.4
  of 6 cores → server-side ceiling, not client, not CPU.
- 6 jstacks under 2×100k writes: SEP workers 156 samples WAITING in `TrieMemtable$MemtableShard.put` (shard lock)
  vs ~46 RUNNABLE total → **write ceiling = memtable shard-lock contention** (the mechanism routing claims to remove).
- Smoke: wroute + wpin fire (CqlIngressRouted ~708k / 15 s @50k, 6 shards within 1.5%); wpin pins Shard-i → CPU 22+i.
- A/B launched 10:5x UTC from frozen `scratchpad/rig-p8/run.sh`: RUN=p8 PROCS=2 rates 90k/150k/175k (~50/80/95% of
  185k knee) + 260k overload-capacity step (replaces CAP, whose window is wrong), order off,wroute,wpin,wpin,wroute,off;
  then RUN=p8d DURABLE=false off,wroute,wroute,off; then teardown.sh (chained, runs on abort too).
- 11:46 main A/B done (AB1 rc=0). 12:09 DURABLE=false control aborted at wroute-r1 175k: Mac network outage
  ("Network is unreachable"). **TEARDOWN VERIFIED 12:10:38** (servers + network gone; hcloud list rc=0 empty).
- Verdict + tables: findings §Phase 7 `p8` — pre-registered rule MET (wpin wide margin, wroute thin at 150k);
  contended puts 11–16% → 0.0%. Control partial (one round). Open: config-only alternative (memtable shards /
  concurrent_writes) untested.
