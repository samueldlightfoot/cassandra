# Findings — Core scaling

## Inherited (before any run)
- 6-vCPU single-node capacity (ccx53, cpuset 6 vCPU, RF=1): reads ~330–350k/s (`../cloud-locality-gate/findings.md`
  §p6b, §p7); writes ~200k/s off, 221–225k wpin/shards4x (`../write-routing-hardening/findings.md` A1).
- One stress process drives ~300k reads/s; one write process saturates near 150k (`../cloud-locality-gate/rig/sweep.sh`).
- Trunk baseline = merge-base `50ddce8455` (trunk has moved 595 commits since; merge-base isolates the branch's own changes).

## Critique of rev 1 (Fable, 2026-11-29) — all adopted into rev 2
Blocking (spot-checked by main session: NativeTransportService.java:69 `new EpollEventLoopGroup()` takes no count;
72affbc206 + 34f636c0fb are in 50ddce8455..trunk; cassandra.yaml recommends concurrent_writes = 8 × cores;
`--concurrency` default 100 in Run.kt):
- B1 E(N) had no hardware calibration (per-vCPU capacity falls on any software: SMT, boost, memory bandwidth;
  guest topology misreports) → H(N) calibration, cpusets = whole measured L3 groups.
- B2 verdict had no interaction term (constant +15% would read as "lever at scale"; "R or W" = two shots) →
  G(N), G(top)/G(low), per-workload verdict.
- B3 trunk/controls not tuned (NTR 128, concurrent_* 32 at every point; inline runs on 2N netty loops) →
  tuned SEDA grid; best SEDA is the comparator.
- B4 merge-base only; trunk HEAD has a coordinator-local read optimisation (72affbc206) on exactly the R path →
  HEAD for Q1, merge-base for branch arms, bridging cell.
- B5 NIC single-queue, no node RPS, circular loadgen probe, fleet undersized vs its own rule (8 not 4–5) →
  unconfined ceiling probe, node RPS, IRQ/RPS CPU gate.
- B6 capacity undefined (one overload step, short windows, client drops) → ladder, latency-bounded capacity,
  server-side completed counts.
- B7 connections uncontrolled across core points → fixed per vCPU + sensitivity; explain the 32-conn artefact.
Should-fix adopted: low-point re-run for drift; second instance; compare TPC vs best non-TPC (not trunk);
GC flag at 1%; marginal CPU/op from a 40% step; DURABLE=false cell; observer-cost cuts (no perf stat, no in-window
jstacks, no parquet); CV on capacity step + half-vs-half; `--pg sequence` fill; drop `--concurrency`.
Estimate: ~18 rig-hours (early exit after Phase A ≈ 7 h); fleet ≈ 176 dedicated vCPU.

## Rev 3 timing (2026-11-29)
Rev 2 ≈ 18 h came from ~70 arm-runs × 12–15 min (restart + refill + JIT ≈ 3.5 min; 4-step ladder at 60 s warm +
120 s measured). Code facts behind rev 3's cuts (all verified in `src/java`):
- Live-settable SEDA knobs: `SEPExecutor.setMaximumPoolSize` (SEPExecutor.java:356) on an MBean registered as
  `org.apache.cassandra.<jmxPath>:type=<name>` (:76-81) — NTR = `transport:type=Native-Transport-Requests`
  (Dispatcher.java:71-74); `nodetool setconcurrency` (tools/nodetool/SetConcurrency.java) for READ/MUTATION;
  `AbstractShardedMemtable` `setDefaultShardCount` MBean (:78) applies to new memtables.
- TPC flags are `static final` (CqlShardRouter.java:117 `INLINE_READS`; SelectStatement.java:389 /
  StorageProxy.java:2604 `ASYNC_COORDINATOR_READS`) → TPC arms must restart.
- 45 s windows: earlier rounds replicated within 0–1.5% (cloud-gate p8 table); guarded by the adaptive re-run.
Estimate: 0 0.75 h, A 1.6 h, B 2.7 h, C 0.6 h (+0.5 conditional), D 0 or 1.5 h → ≈ 5.5 h (7.5 h positive; 2.5 h
early exit).

## Outcome 2026-12-01 — STOPPED by user before a verdict; design confound found
Rig: one ccx63 (48 vCPU) node, 8 × ccx43 loadgens, hel1. Node layout (c2c ×2): hk 0-3, low 40-47 (8 vCPU),
mid 4-15+40-47 (20), top 16-47 (32). Trunk HEAD 2249e37b51 (jar 16a2d65a). Raw: `results/full2*/`, `results/diagC/`
(archive with mpstat: `results/full2-all.tar.xz`; raw .hlog not kept — reduced histograms are in each step's json).

### Connection count, not core count, sets the client tail (diagnostic `diagC`, same rig, R, memtable-resident)
| Point | Offered | Connections (total) | p50 ms | p99 ms | p999 ms | server p99 ms | CPU µs/read |
|---|---|---|---|---|---|---|---|
| 32 vCPU | 381k | 32 (1/vCPU) | 0.39 | 0.71 | 2.7 | 0.04 | 29.7 |
| 32 vCPU | 381k | 256 (8/vCPU) | 6.34 | 14.9 | 20.9 | 0.05 | 43.3 |
| 32 vCPU | 381k | 1024 (32/vCPU) | 11.7 | 237 | 661 | 0.05 | 43.6 |
| 8 vCPU | 290k | 64 (8/vCPU) | 0.87 | 4.1 | 12.2 | 0.18 | 26.8 |
| 8 vCPU | 290k | 256 (32/vCPU) | 3.49 | 15.4 | 25.3 | 0.10 | 26.4 |
- 256 connections give p99 ≈ 15 ms at both 8 and 32 vCPU; Cassandra's coordinator p99 stays ≤ 0.2 ms. The added
  latency is outside the request path SEDA runs (connection handling / network / client), and grows with connections.
- At 32 vCPU, more connections also cost +46% CPU per read (29.7 → 43.3 µs); at 8 vCPU no CPU change.
- **The frozen design (8 connections per vCPU) gives the top point 4× the connections of the low point**, so its
  top-point latency-bound capacity collapses for a reason unrelated to SEDA: A/top/R/default failed the 10 ms bound
  at every rung 381k–744k (p99 15–22 ms) while completing 744k reads/s at server p99 0.12 ms.
  → No scaling verdict (Ê) can be drawn from this run. A rerun must fix the total connection count across points
  (64 total reproduces every low-point number measured; 1/vCPU at top gave p99 0.71 ms at 381k).

### Low point (8 vCPU, 64 connections) — valid, trunk HEAD, SEDA tuning grid (restart mode, warmed)
- Reads: default config (ntr 128 / cr 32) is the best SEDA config: 415k reads/s at p99 ≤ 10 ms (confirm run).
  The same config measured 357k in the default search 40 min earlier → **capacity repeatability ±8% (16% spread)**
  near the p99 bound: p99 swings 5–30 ms step to step; one failing step lowers the bracket.
- Writes: default 117.6k writes/s (Phase 0: 119.8k, within 2%). Tuned **cw 64 / 32 memtable shards: 185k (+58%)**;
  cw 32 / 32 shards: 157k. Confirms the earlier finding that default memtable sharding is mis-sized for writes.
- Live-set ≡ startup-set: writes yes (150.6k vs 150.5k); reads no (328k vs 320k, 2.5%) → grid uses restarts.

### Harness defects found only at full scale (all fixed in rig/, see task_plan implementation notes)
1. Uneven L3 groups per instance → `pick_points`. 2. Loadgen NIC softirq on one core (no RPS) → `lg_rps`.
3. Step tags reused across phases + leftover per-process files → tag prefix + per-step cleanup.
4. Watchdog kill (`pkill -P`) fired the teardown → process-group kill. 5. Grid restarts measured a cold JVM →
warm-up. 6. Deep overload (GC spiral, millions queued) poisoned following steps → `recover()` restart.
7. Fleet sizing from an overloaded ceiling step asks for ~2× too many loadgens (not fixed; capped by the IP limit).

### For a rerun (not started)
- Fixed total connections across points (pre-register the number; show the low-point results at it).
- Capacity method: the 16% repeat spread is larger than the TPC thresholds (G ≥ 1.15). Needs repeated rungs at the
  bracket edge (e.g. pass = 2 of 3) or a lower-variance criterion (p99 over a longer window, or p99 at fixed
  fraction of saturated throughput), pre-registered before data.
- Cost basis (live hel1 gross): ccx63 €1.39/h, ccx43 €0.45/h; Phase 0 ≈ 1.5 h; each restart-grid config ≈ 4.5 min.
