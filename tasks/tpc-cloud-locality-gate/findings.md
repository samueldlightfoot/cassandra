# Findings — Cloud read-locality gate

## Inherited (2026-07-16, read-sharding increment)
- Variant A (route coordinator-local read to shard executor) = net regression on 6C/12T shared-L3 Xeon:
  light p99 4→27ms, +57% CPU; near-knee 0→1.3M timeouts.
- Cost = two cross-thread handoffs per read (submit + completion unpark), not allocations (Fable).
- No data affinity as built: shard from `MutationShardRouting.shardForKey` (memtable boundaries); data in
  sstables behind global chunk/page cache; `ShardExecutors` threads unpinned
  (`executorFactory().localAware().sequential("Shard-i")`, `SHARD_COUNT = availableProcessors`).
- Last code (tip `e3e5d29cba`): `cql_read_routing_max_queue` (128) sheds to `Stage.READ`; dtest-green,
  never perf-tested.

## Hetzner Cloud facts (2026-11-08)
- No servers live at session start. SSH key `mac-ed25519` registered.
- Dedicated types / hel1 gross €/h: ccx43 16 vCPU 0.53 · ccx53 32 vCPU 1.03 · ccx63 48 vCPU 1.64.

## Phase 0 — topology (2026-11-08)
- **Dedicated-core quota blocks ccx53**: `hcloud server create --type ccx53` → `dedicated core limit exceeded
  (resource_limit_exceeded)`. ccx43 (16) succeeds, so the project limit is 16–31 dedicated vCPU. Raising it is
  a Hetzner Console request (user action). Gate needs cass ccx53/63 + loadgen ccx43 = 48–64.
- **ccx43 guest topology** (AMD EPYC-Milan, 2.0GHz BIOS label): 8 cores × 2 HT, 1 socket, 1 NUMA node,
  **one 32 MiB L3** shared by all 16 vCPUs; private 512 KiB L2 + 32 KiB L1d per core. 8 cores × 32 MiB = exactly
  one Milan CCD. → **ccx43 is a single-L3 box: fails the gate**, same class as the old Xeon (only the private L2
  is bigger: 512 vs 256 KiB). Steal 0.00% over 20s idle.
- Topology is what QEMU *declares*; whether the vCPUs really sit on one CCD is unverified (a core-to-core
  latency matrix would check). Open: does ccx53/ccx63 declare 2/3 L3s (16/24 cores = 2/3 CCDs)?
- **ccx53 declared topology LIES**: guest reports 16 cores × 2 HT, **one 32 MiB L3** for all 32 vCPUs, 1 NUMA.
  Impossible on Milan (≤8 cores per CCD/L3). `lscpu`/sysfs cannot be used to find L3 domains on Hetzner.
- **Measured (core-to-core ping-pong, `c2c.c`, `blocks.py`, raw in `data/`)**: 4 groups of 8 vCPUs —
  **0-7, 8-15, 16-23, 24-31** = 4 real L3 domains (4 CCDs). Round trip intra-group median **~243 ns**,
  cross-group **~563 ns** (2.3×). Identical grouping across 3 runs incl. a guest reboot → stable, pinnable.
- Declared SMT pairs (2-3, 4-5…) median 218 ns vs other intra-group 244 ns: ~10%, far short of a shared-L1/L2
  sibling gap → declared pairing doesn't match hardware; treat each group as 8 vCPUs sharing one L3.
- Absolute ns not calibrated against bare-metal Milan (VM may inflate); decisions rest on the ratio + stability.
- Placement is per instance: **re-run `c2c` (~1 min) on every new instance before pinning** — don't assume.
- **Phase 0: PASS** on ccx53. Steal 0.0–0.2% idle.
- **Gate rig `tpc-cass` (ccx53, 2026-11-08) has a DIFFERENT layout: groups 0-3, 4-15, 16-27, 28-31
  (4/12/12/4)** — clean bimodal split (intra med 245 max 316 ns; cross med 546 min 492 ns), so not a threshold
  artifact. Layout is per instance → pinning must take measured groups as input, uneven sizes included.
  Raw: `data/c2c-tpc-cass.txt`.

## PMU in the guest (tpc-cass, 2026-11-08)
- Core counters work (`cycles`, `instructions`, `cache-misses`, `context-switches`); **`LLC-load-misses` not
  supported** (AMD L3 uncore PMU not exposed to the guest).
- **Zen3 fill-source events ARE exposed** (`perf list`; 2s idle system-wide sample in parentheses):
  `ls_dmnd_fills_from_sys.lcl_l2` (137M) · `.int_cache` = own CCX L3 / sibling L2 (30.5M) ·
  **`.ext_cache_local` = a different CCX's cache, same node (8.6M)** · `.mem_io_local` = DRAM (1.3M).
  → the gate measures cross-chiplet fills per read DIRECTLY instead of an LLC-miss proxy.

## Harness validity (2026-11-08)
- **Stress ramp:** upstream easy-cass-stress starts at 10% of `--rate`, +10%/5s after 10s (~55s to target) →
  fresh 30s runs delivered 0.266× offered. Fixed with local `--no-ramp` (branch `no-ramp-flag`). Client count ==
  server `Local read count` delta (3,197,864), so the count plumbing was always right.
- **Client warm-up:** per-second parquet at 100k: second 0 p99 ~200 ms (fresh client JVM), then 1.0–1.3 ms.
  Harness drops the first 3 s (`pq_stats.py`). Service ≈ request (CO-corrected) latency → no client queueing at 100k.
- **Cassandra young GC is the remaining tail:** spikes at s10/s26 (16 s apart) match server `Pause Young`
  16.6 s apart, 20–27 ms at 100k (95–229 ms seen at higher load; eden grows to ~15 GB of the 24 GB heap).
  Real, arm-independent; reported, not trimmed. 100k steady: p50 0.58 / p99 1.32 / p999 15.3 ms.
- **`perf stat -p` overhead:** Cassandra 10.5 → 13.2 cores at the same 100k (≈ +25%). `perf stat -a`: 10.4 → 10.8
  (≈ +3%, noise). Harness uses `-a`; per-read counts then include kernel networking etc. (same in every arm).
  No counter multiplexing (all events 100%); NMI watchdog off.
- **Ceiling above ~300k is not yet attributed:** client queue drops start at 300k offered while Cassandra still
  has headroom; loadgen (ccx43, 16 vCPU) suspected. Gate operating points stay below it until attributed.
- Cost/read is high for memtable reads: ~10.5 cores at 100k ≈ 105 µs CPU/read (old rig measured ~106 µs).

## Baseline, routing off (ccx53 `tpc-cass`, K=500k, 2026-11-08) — `results/base-off-500k/summary.txt`
| offered | delivered | cass cores | p50 / p99 / p999 ms | errors | cycles/read | int_cache/read | ext_cache_local/read |
|---|---|---|---|---|---|---|---|
| 100k | 98.5k | 8.3 | 0.72 / 3.77 / 28.7 | 0 | 156k | 479 | 122 |
| 200k | 197k | 8.7 | 0.53 / 1.62 / 13.0 | 0 | 143k | 392 | 108 |
| 300k | 297k | 10.1 | 0.56 / 2.72 / 14.2 | 2.5k | 118k | 281 | 87 |
| 400k | 396k | 13.3 | 0.69 / 595 / 930 | 32k | 121k | 252 | 91 |
| 500k | 483k | 16.2 | 2.39 / 2253 / 2535 | 224k | 123k | 193 | 88 |
- DRAM fills/read = 0 at every point: the 95 MB memtable stays cache-resident box-wide.
- Cross-chiplet fills (`ext_cache_local`) are ~25–30% of L3-level fills (int + ext) with routing off — a
  measurable target for pinning. Per-read counts fall with load (batching amortisation), so compare arms at the
  same offered rate only.
- Clean range ≤ ~300k. Above it the client queues/drops while Cassandra has CPU headroom; loadgen suspected,
  unattributed. Per-read counters are system-wide (`-a`) and include kernel/network work.
- 100k p99 (3.77 ms) is worse than 200k (1.62 ms) in this run; the earlier single-process 60 s diagnostic gave
  1.32 ms at 100k. Treat p99 run-to-run spread as ≥2× until rounds are repeated; the gate needs ≥2 interleaved
  rounds per arm.

## Session 2 (2026-11-08 afternoon) — same IPs reassigned, new instances
- **Third layout:** `tpc-cass` #2 = **6 groups 0-1/2-9/10-13/14-17/18-23/24-31** (2/8/4/4/6/8), clean gap
  (intra ≤350 ns, cross ≥475 ns). Raw `data/c2c-tpc-cass-2.txt`. Layouts so far: 4×8, 4/12/12/4, 2/8/4/4/6/8.
- **Pinning verified on Linux:** every `Shard-N` thread's `Cpus_allowed_list` = its group (pinned_check.sh);
  `ShardLocalReadRouted` 383,277 vs 383,536 reads.
- **Classpath pollution found + fixed:** lib/ carried `cassandra-accord-6.0-alpha2` (Aug, same size but
  different bytes from 7.0) and `-6.0-alpha3` (trunk, Oct 25); alpha2 loaded first. Removed; rig has only
  `cassandra-accord-7.0-SNAPSHOT`. The morning baseline ran on the polluted classpath → superseded by the A/B's
  `off` arm. Clean-classpath 200k: p99 1.15 ms, 6.6 cass cores (vs 1.62 ms / 8.7).
- **cass.sh stop race fixed:** dying JVM leaves pgrep before releasing 7199/9042 → next start BindException.
  stop now waits for both ports.
- **Ceiling >300k = LOADGEN:** 400k offered → 1 process: 394k delivered, 53.8k client errors, loadgen 56–83%
  busy per vCPU; 2×200k processes: 392k, 8.4k errors, 68–91% busy. Cassandra ~13/32 cores. Gate points
  100k/200k/300k.
- Box #2 at 200k (off): int_cache 173 vs ext_cache_local 140 per read — smaller groups → more cross-chiplet
  fills than box #1 (392 vs 108).

## Gate A/B, K=500k, box #2 (6 L3 groups) — PARTIAL (2026-11-08)
Order planned off/routed/pinned/pinned/routed/off; completed off-r1, routed-r1, pinned-r1, pinned-r2 @100k only.
The run aborted at pinned-r2 200k (0 reads) because the Mac lost DNS (same outage broke the auto-teardown).

| arm | rate | cross-chiplet fills/read | own-chiplet L3 fills/read | cycles/read | instr/read | cass cores | p50 / p99 ms |
|---|---|---|---|---|---|---|---|
| off | 100k | **161** | 209 | 156k | 113k | 4.0 | 0.46 / 1.03 |
| off | 200k | **134** | 176 | 126k | 91k | 6.1 | 0.45 / 1.12 |
| routed | 100k | 421 | 485 | 309k | 165k | 8.1 | 0.55 / 1.28 |
| routed | 200k | 381 | 404 | 256k | 128k | 13.6 | 0.61 / 1.86 |
| pinned | 100k | **382 / 397** (r1/r2) | 454 / 512 | 290k / 299k | 154k / 160k | 7.5 / 7.8 | 0.56 / 1.33, 0.55 / 1.28 |
| pinned | 200k | **366** | 386 | 253k | 127k | 13.3 | 0.60 / 1.75 |
(300k: all arms hit loadgen-side queueing, p99 114–622 ms — not usable for comparison.)

- **Pre-registered row 1 fires: pinned cross-chiplet fills/read are NOT lower than off — 2.4–2.7× higher.**
  Pinning vs unpinned routing: −4 to −9% only. Pinning verified in effect (pinned_check: every Shard-N on its group).
- Routing (either arm) ~doubles cycles and cores per read and adds ~40% instructions/read → real extra software
  work, not only cache traffic.
- **Confound (why row 1 does not yet end the pivot):** Variant A hands each read to the shard thread and back;
  parse/coordinate/serialize stay on unpinned NTR/netty threads on any chiplet. The handoffs move request and
  result lines across chiplets on every read whatever the data's home, so this measures Variant A's handoff
  cost, not the locality ceiling. Discriminating test = whole-read on the shard (one place per read), or pin the
  NTR/netty path to the same group as the shard.
- Only one complete round per arm; off-r2 / routed-r2 not run. Direction is large (2.4×) vs round spread
  (pinned 382 vs 397 = 4%), so it is unlikely to flip, but it is unreplicated.
- **Fourth layout (2026-11-08 eve): 0-5 / 6-21 / 22-31** (6/16/10). A 16-vCPU group = one CCD's 8 cores × 2 SMT.
  First c2c run showed overlapping groups from noise on vCPU 8 alone (674/1072 ns outliers); re-run clean.
  → blocks.py output must be sanity-checked (groups disjoint) and c2c re-run on overlap.
- **Smoke test, all arms (layout above, RF=1, 10 s @ 20k mixed):** off: no routing; pinned:
  ShardLocalReadRouted=103,241 of 103,240 reads; whole: CqlIngressReadRouted=103,337 =
  ShardLocalReadOwnerInline=103,337 of 103,337 reads → every read routed at ingress and read inline on its owner.

## Gate A/B `ab4` — off / pinned (Variant A) / whole (ingress read routing), K=500k RF=1, 2 rounds (2026-11-08)
Layout 0-5;6-21;22-31. Order off,pinned,whole,whole,pinned,off. `results/ab4-500000-*`. Teardown verified.
Counters prove each path: whole 14,586,873 ingress-routed = 14,586,873 owner-inline; pinned 14.58M local reads
handed to shards; off all zero.

| per read (r1/r2) | rate | off | pinned (2 handoffs) | whole (owner, 1 hop each way) |
|---|---|---|---|---|
| cross-chiplet fills (`ext_cache_local`) | 100k | **78/78** | 222/224 | **86/89** |
| | 200k | **66/69** | 172/171 | **80/79** |
| own-chiplet L3 fills (`int_cache`) | 100k | 338/381 | 767/768 | 421/398 |
| cycles | 100k | 118k/117k | 258k/261k | 123k/125k |
| | 200k | 101k/106k | 196k/192k | 116k/114k |
| instructions | 100k | 91k/89k | 130k/130k | 91k/94k |
| cass cores | 100k | 5.1/5.4 | 7.6/7.6 | 5.0/5.2 |
| p50 / p99 ms | 100k | 0.69/1.88, 0.70/1.54 | 0.75/1.37, 0.75/1.55 | 0.77/2.32, 0.76/2.49 |
| | 200k | 0.53/1.51, 0.53/1.58 | 0.71/62.2, 0.72/2.66 | 0.57/2.02, 0.57/1.80 |
DRAM fills (`mem_io_local`) 0 in every cell — counter validity unconfirmed (control K=2M tests it).

- **Variant A's cost was its handoffs:** whole vs pinned = −60% cross-chiplet fills, ~½ cycles, instructions back
  to baseline. The two extra handoffs cost ~136 cross-chiplet fills and ~135k cycles per read.
- **Data locality earns nothing here:** whole and off share the same hop structure (netty loop → worker → loop
  flush); only the worker's placement differs (owner's chiplet vs any NTR thread). Whole is +12–18% cross-chiplet
  fills, +5–11% cycles, p99 ~+0.3–0.8 ms. **Pre-registered row 1 fires on a hop-matched comparison.**
- Interpretation: cross-chiplet traffic per read is dominated by handoffs and globally shared state (queues,
  metrics, allocation, response path), not partition data. A memtable point read touches few data lines.
- Caveat (window): per-group data share = 95 MB × 6/32, 16/32, 10/32 ≈ 18 / 48 / 30 MB vs 32 MiB L3 each — the
  16-vCPU group overflows its L3. Controls at K=100k (fits) and K=2M (≫ all L3) running.

## Controls `ctl` — dataset size, off vs whole, 2 rounds each (2026-11-08) — `results/ctl-*`
| per read (r1/r2) | rate | 19 MB off | 19 MB whole | 380 MB off | 380 MB whole |
|---|---|---|---|---|---|
| cross-chiplet fills | 100k | 77/78 | 87/90 | 81/81 | 90/89 |
| | 200k | 68/70 | 76/82 | 72/72 | 77/78 |
| cycles | 100k | 116k/121k | 126k/126k | 127k/127k | 132k/130k |
| p99 ms | 100k | 1.56/1.54 | 2.15/2.44 | 1.48/1.53 | 2.51/2.51 |
- Whole routed 100% at every point (e.g. 14,585,673 ingress = 14,585,673 owner-inline).
- **Whole − off gap is the same at 19 / 95 / 380 MB** (+10–15% cross-chiplet fills, +4–8% cycles, p99 +0.5–1 ms).
  A data-locality win would favour whole near 95 MB (each group's share ≈ its L3) and vanish at 19 MB / 380 MB.
  No such window exists.
- **Counters barely move with a 20× dataset** (77 → 81 cross-chiplet at 100k, off): per-read cache traffic is the
  request machinery, not partition data.
- **`mem_io_local` (DRAM) reads 0 even at 380 MB → the DRAM fill-source counter is not functional in the guest.**
  `ext_cache_local` is responsive (tripled under Variant A), so the cross-chiplet conclusion stands; DRAM claims
  from this guest are invalid.
- K=2M fill flushed once (sstables=1; partitions estimate ~4M double-counts memtable + sstable). Equal across arms.

## VERDICT (2026-11-08): read-locality gate → STOP
Pre-registered Phase 3 row 1 ("pinned/whole cross-CCX fills/read not lower than off → end the read-locality
pivot") fires on the clean, hop-matched comparison (whole vs off), replicated 2 rounds, at 3 dataset sizes, on a
box with 3 measured L3 domains. Placing the read on its data's chiplet does not reduce cross-chiplet traffic,
CPU or latency for memtable point reads; it is slightly worse (single-thread shard executors vs the
load-balancing NTR/SEP pool).
What the gate DID find:
1. Handoffs are the dominant cost: Variant A's two extra handoffs ≈ +136 cross-chiplet fills and ≈ +135k cycles
   per read (~2×). Any read design must minimise hops, not place data.
2. If TPC has a read lever on this hardware, it is **hop elimination** — execute the request on the thread that
   owns the connection (Seastar: connection owned by a shard + shard-aware client → zero hops) — not data
   placement. That is a different hypothesis with a different test (run reads inline on the netty loop / NTR
   bypass vs off); it is NOT established by this gate.

## Against the paper (Enberg/Rao/Tarkoma ANCS'19, `tpc-migration-planning/findings-tpc-paper.md`)
Our results so far sit in the regime where the paper predicts TPC LOSES:
| paper precondition for the win | our gate runs |
|---|---|
| **Loaded tail** — TPC loses at low concurrency (C3) | VIOLATED: 100k/200k reads/s = 5–7 of 32 vCPU (~20% busy); loadgen caps ~300k so the knee was never reached |
| **IRQ affinity + irqbalance off** — their biggest tail lever (C1) | VIOLATED/unrecorded: virtio NIC IRQs unmanaged; not captured per cell (breaks our own C1 rule) |
| **Pinned, dedicated cores, no oversubscription** (C2/C5, I0 note) | VIOLATED: shard arms = 32 shard threads on top of SEDA pools on 32 vCPUs; inline arm = 64 unpinned netty loops |
| Shared-nothing data + per-thread allocator | partial (per-shard memtable only) |
The paper also predicts the measured handoff cost (its item 1 / our C2: steering cost = thread wake-ups) —
consistent with Variant A's ~135k cycles/read. So "no benefit" holds for **light load**; it is not a refutation
of TPC under the paper's conditions. Next: Phase 6 (loaded, IRQ-managed) below.

## Phase 5 — hop elimination, light load (`hop`, off vs inline, 32 connections, K=500k, 2 rounds)
Inline fired on every read (14,636,768 = CqlInlineReads = local-inline). Teardown verified 18:47:24.
| per read (r1/r2) | rate | off | inline |
|---|---|---|---|
| cycles | 100k | 133k/139k | 91k/86k (−35%) |
| | 200k | 100k/98k | 61k/59k (−40%) |
| instructions | 100k | 94k/96k | 81k/78k (−15%) |
| cross-chiplet fills | 100k | 92/97 | 49/46 (−50%) |
| context switches | 100k | 2/2 | 0/0 |
| p99 ms | 100k | 18.2/18.7 | 14.9/14.0 |
| | 200k | 20.7/20.6 | 15.9/16.8 |
- Pre-registered Phase 5 rule (inline beats off on cycles/read AND p99, both rates, both rounds) is MET.
- **Two caveats block a claim:**
  1. **OS CPU time per read is unchanged** (box busy 15–16% both arms; cass cores 4.1–4.3 vs 4.0–4.2 at 100k)
     while PMU cycles fall 35–40%. In a KVM guest the PMU can stop during hypervisor-handled spin/halt-poll time
     that the OS still charges as busy. Treat the cycle saving as unconfirmed.
  2. **32 connections inflated latency for both arms** (off p50 9.5 ms at 200k vs 0.5 ms with 8 connections in
     earlier runs). The p99 gain is real relative to off but sits on a queueing artifact.
- Resolution: saturated throughput under CPU confinement (Phase 6) — needs no PMU — plus server-side latency
  per step to locate the 32-connection queueing.

## Phase 6 set-up facts (box layout 0-1/2-11/12-27/28-31, 2026-11-08 night)
- **NICs are single-queue** (`ethtool -l`: combined 1) on both boxes: all private-network RX for the load lands
  on one vCPU's IRQ. The per-vCPU managed IRQs that refuse re-pinning are the disk's `virtio5-request` queues
  (irrelevant for memory reads). irqbalance not running on the image. Private NIC IRQ 74 re-pinned to 2-11 →
  effective vCPU 7 (other chiplet from Cassandra) = the paper's IRQ config.
- **Client latency with 32 connections is a client/network artifact:** Cassandra's coordinator read p99 was
  42 µs (8 conns) vs 35 µs (32 conns) while client p99 was 1.15 vs 16.6 ms. Phase 6 uses 8 connections.
- **`pidstat -p` under-reports a confined JVM:** 2.6 "cores" while all 6 confined vCPUs were 97–98% busy
  (mpstat -P ALL). All earlier `cass_cores` figures are suspect; sweep now reports busy over the cpuset.
- **PMU undercounts in the guest:** 37k cycles/read × 297k reads/s ≈ 4.5 cores vs 6 vCPUs ~98% busy. Together with
  the Phase 5 mismatch: per-read cycle/instruction counts from this guest are not trustworthy in absolute or
  relative terms. Decisions use time-based CPU, throughput and latency only.
- **Off knee, Cassandra on 6 vCPUs (12-17):** 250k offered → 246k, p99 20 ms; 300k → 297k, p99 378 ms (all 6 CPUs
  ~98%). ≈ 24 µs CPU per read at saturation. Loadgen per-core 28–43% (one RX core 64%) → not the limit.
- Confinement removes most of the unconfined CPU (unconfined arms used far more CPU per read — oversized pools
  spinning on 32 vCPUs), a caveat on every unconfined comparison.

## Phase 6 run `p6` — loaded, Cassandra on 6 vCPUs (12-17), NIC IRQ on another chiplet, 8 conns, 2 rounds
Inline fired on 100% of reads. Teardown verified 19:47:21.
| p99 ms (r1/r2) | 125k | 200k | 240k | 300k |
|---|---|---|---|---|
| off | 2.16/2.34 | 4.53/3.70 | 9.94/13.02 | 281/460 |
| inline | **1.64/1.60** | **1.87/3.11** | **5.04/3.88** | **160/272** |
p50 at 240k: off 1.17/1.21, inline 0.85/0.85 ms. Pre-registered Phase 6 rule (inline p99 better at ≥80% of knee,
both rounds) MET. Its CPU column (`cass_cpus_busy`) is invalid — see next section.

## Measurement corrections (2026-11-08 night)
- **Sweep mpstat busy was diluted:** its window opened ~10–15 s before load (routing/nodetool calls in
  between). Tightly timed check at 125k: mpstat 80.5% of 6 vCPUs = 4.83 cores; JVM utime+stime = 4.67 cores —
  they agree, the sweep's 35% did not. JVM CPU from /proc/<pid>/stat (`jvm_cpu: us_per_read`) is now the CPU
  metric; window aligned to load.
- The "pidstat under-reports" note above is retracted as stated: pidstat sampled the same misaligned window.
- Box (layout 0-1/2-3/4-5/6-11/12-21/22-27/28-29/30-31 — sixth distinct layout): Cassandra on 22-27, NIC IRQs on
  6-11 (effective 8/11). JVM AvailableProcessors=6. Off at 125k ≈ 37 µs CPU/read (4.7 cores).
- Smoke capacity (off, 2 × 200k processes): 335k delivered, 18.4 µs CPU/read, all 6 vCPUs ~77% busy in a
  diluted window → Cassandra-bound near 335k.

## Phase 6 `p6b` — DEFINITIVE hop-elimination result (Cassandra on 6 vCPUs 22-27, NIC IRQ on another chiplet)
JVM CPU from /proc (exact), 8 connections, K=500k RF=1, order off,inline,inline,off. Inline fired on 100% of reads.
Teardown verified 20:32:26.
| (r1/r2) | rate | off | inline | Δ |
|---|---|---|---|---|
| CPU µs/read | 125k | 38.3/38.6 | 27.4/27.2 | **−29%** |
| | 200k | 27.4/27.6 | 22.0/21.8 | **−20%** |
| | 240k | 23.8/24.0 | 20.0/20.0 | **−16%** |
| p99 ms | 125k | 2.63/2.49 | 1.84/1.43 | **−36%** |
| | 200k | 4.70/4.85 | 2.42/2.44 | **−49%** |
| | 240k | 7.96/8.42 | 4.49/4.67 | **−44%** |
| p50 ms | 240k | 1.13/1.18 | 0.85/0.89 | −25% |
| p999 ms | 200k | 14.9/18.8 | 17.5/14.1 | ≈ (GC) |
| capacity, 2×200k offered | sat. | 332k/335k (18.9/18.7 µs) | 348k/340k (17.9/17.8 µs) | **+3–4%** |
- **Pre-registered Phase 6 rule MET on clean metrics → hop elimination is a real lever.**
- Mechanism matches the paper's C2 (wake-up = unit of steering cost): the saving is largest at moderate load
  (pool threads park between requests → each NTR/read-stage handoff pays a wake) and shrinks at saturation
  (nothing parks; handoffs are cheap): −29% → −16% → capacity +3–4%.
- p999 unchanged: GC-dominated in both arms.
- Scope: RF=1, CL ONE, single node, memtable-resident, the synchronous read path run on the event loop.
  Production needs an async read path (event loop must never block on disk or a remote replica) plus connection
  ownership / a shard-aware client to keep the zero-hop property at RF=3.

## Phase 6 `p7` — locality under load: VERDICT STOP (data ownership), hop elimination replicated
Cassandra on 6 vCPUs split 3+3 across two L3 groups (6-8, 22-24), shards pinned 3+3 (verified both rounds), NIC
IRQs on a third chiplet, 8 conns, K=500k, order off,whole,inline,inline,whole,off. Teardown verified 21:31:17.
| (r1/r2) | rate | off | whole (data-owner shard) | inline (event loop) |
|---|---|---|---|---|
| CPU µs/read | 125k | 39.3/40.8 | 41.2/41.4 | **29.1/28.4** |
| | 200k | 28.2/28.4 | 29.6/31.7 | **22.8/22.5** |
| | 240k | 24.1/24.5 | 28.2/29.9 | **20.6/21.0** |
| p99 ms | 125k | 2.7/3.1 | 4.6/3.6 | **2.0/1.9** |
| | 200k | 6.0/7.1 | **2239/2816 (collapse)** | **3.2/2.4** |
| | 240k | 11.3/29.9 | 3874/4066 (collapse) | **6.1/5.8** |
| capacity (2×200k) | sat. | 330k/331k @ 19.8/20.3 µs | 325k/314k @ 29.1/32.2 µs | **343k/353k @ 17.6/17.2 µs** |
- **Pre-registered p7 rule: whole does NOT beat off** (more CPU per read at every rate; collapses from 200k on:
  6 single-threaded shard executors sharing 6 vCPUs with netty loops and SEDA pools → head-of-line blocking).
  Data-ownership line closed under load as well as at light load.
- **Inline replicates p6b on a different box and a split-chiplet set:** CPU/read −26/−20/−15%, p99 −33…−60%,
  capacity +4–7%.

## Phase 7 `p8` — writes under load: VERDICT MET (write routing pays), 2026-11-09
Box: two measured L3 groups `0-15;16-31`. Cassandra confined to 22-27 (6 vCPU, JVM AvailableProcessors=6), NIC/virtio
IRQs on 0-15, irqbalance off. Write-only (readrate 0) overwrite of K=500k partitions, RF=1, periodic commitlog,
TrieMemtable **offheap_objects** (see harness fixes), 2 stress processes × 8 connections. JVM CPU from /proc.
Order off,wroute,wpin,wpin,wroute,off. Rates from the knee probe (off plateaus at ~185k delivered): 90k / 150k / 175k
≈ 50/80/95%, plus 260k offered as the capacity step.

| (r1/r2) | 90k | 150k (80%) | 175k (95%) | capacity (260k offered) |
|---|---|---|---|---|
| **p99 ms** off | 2.5/1.8 | 323/223 | 1584/1313 (p50 1281/930) | — |
| wroute | 1.9/4.5 | 222/162 | **96/249** | — |
| wpin | 3.6/3.3 | **68/41** | **30/60** | — |
| **CPU µs/write** off | 46.6/46.4 | 37.0/36.8 | 32.5/32.5 | 30.6/30.2 |
| wroute | 41.3/40.6 | 33.7/33.8 | 30.3/30.2 | 28.0/27.8 |
| wpin | 39.6/39.9 | 33.4/33.4 | 30.4/30.8 | 28.0/29.4 |
| **delivered** off | | | | 200k/200k |
| wroute | | | | **224k/224k** |
| wpin | | | | **224k/221k** |

- **Pre-registered Phase 7 rule MET for both routed arms** (p99 better at ≥80% of knee within each round AND capacity
  +11–12% both rounds). wpin by a wide margin (p99 −70…−98%); wroute is thin at 150k (its r1 222 ms ≈ off r2 223 ms)
  and has a noisier unpinned tail.
- **Mechanism confirmed:** contended memtable puts 11–16% of puts in off (rising with load) → **0.0%** in every routed
  step; misrouted 0; per-shard completed skew 1.3–1.5%; CqlIngressRouted moved in every routed step.
- **Why off saturates:** 6 jstacks under 2×100k (off): SEP workers 156 samples parked in `TrieMemtable$MemtableShard.put`
  vs ~46 RUNNABLE in total. Off plateaus at ~185–200k with the JVM on only ~4.3 of 6 cores — a lock ceiling, not CPU.
- CPU/write −6…−15% (largest at light load, as with reads); p999 at light load is not improved (GC/commitlog).
- 260k-step p99 values are overload queueing (seconds) and are not compared.

### Commitlog-isolation control `p8d` (DURABLE=false) — PARTIAL
Aborted at wroute-r1 175k by a local network outage on the Mac ("Network is unreachable"), not a Cassandra fault.
Completed: off-r1 all steps; wroute-r1 90k + 150k.
| | 90k p99 / µs | 150k p99 / µs | 175k p99 | capacity |
|---|---|---|---|---|
| off, no commitlog | 1.49 / 43.1 | 72.5 / 34.3 | 236 (p50 0.84) | 215k |
| wroute, no commitlog | 1.46 / 37.2 | **12.0 / 29.3** | — | — |
- The commitlog is part of off's ceiling (capacity 200k → 215k without it; 150k p99 223–323 → 72 ms), but routing
  still wins with no commitlog at 150k (p99 −83%, CPU −15%). One round only; not a decision input.

### Harness fixes this phase (all before the A/B)
- `heap_buffers` memtables made writes a GC test: superseded data stays live on-heap until flush (Old Gen +5 GB/min,
  0.7–1.0 s young pauses every ~11 s, p99 26 ms at 100k). → `offheap_objects`; steady pauses 60–80 ms.
- One stress process saturates near 150k writes (reads ~300k) → sweep.sh `PROCS=N`.
- sweep.sh `capacity:` (CAP) divides by MEAS though its window includes JVM start-up and drain (reported 8.6 cores on
  6 CPUs) → replaced by a fixed high-rate step. Step `delivered` uses the same divisor for every arm.
- Mac→Hetzner path corrupted packets during deploy (sshd "message authentication code incorrect"); rsync retry works.

### Scope / not tested
Single node, RF=1, memtable-resident overwrite workload, 6 vCPU. Untested and the first thing a reviewer will ask:
whether **config alone** (more TrieMemtable shards, or lower `concurrent_writes`) removes the same contention without
routing. Replica writes (MutationVerbHandler) at RF=3 not exercised.
- **2026-11-09 follow-up (write-routing-hardening §A1): config alone matches this.** 24 TrieMemtable shards (vs default
  = cores = 6), no routing: capacity 225k/219k, p99 within 2× of wpin (better at 175k). The p8 win is a mis-sized
  default, not something only routing can fix.
