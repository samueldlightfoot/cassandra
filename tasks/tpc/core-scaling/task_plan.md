# Task plan — Core scaling: does SEDA limit Cassandra's core scaling, and does TPC remove the limit?

Revision 3 (2026-11-29). Rev 2 adopted an adversarial critique (findings.md §Critique): rev 1 could not separate
"SEDA stops scaling" from "the VM / NIC / default config stops scaling", and its verdict had no term for a gain
that grows with cores. Rev 3 keeps rev 2's design and cuts rig time (~18 h → ~5.5 h) by tuning SEDA on a live node,
a shorter adaptive capacity search, and conditional phases (findings.md §Rev 3 timing). **PRE-REGISTERED 2026-11-29 (user-approved, before any Phase 0 data).** The Questions,
Definitions, Verdict and validity gates below are frozen; any later change is logged in progress.md with its date and
reason, and the report states it.

## Questions (each answered separately for reads R and writes W)
1. Does Cassandra's best-tuned SEDA capacity per core fall as cores grow, after correcting for the hardware's own
   per-core scaling?
2. Does a TPC mechanism (inline reads / pinned write routing) gain more at the top core point than at the low one?
3. What do the branch's other changes (always-async write path) do relative to trunk?

## What the report may claim
Only the CPU-bound, in-memory, single-node CQL path (KeyValue, 100–200 byte values), RF=1. Not disk-bound reads,
compaction interplay, replication, or "DSE-class" results. A positive result is necessary, not sufficient: it needs
an RF=3 cell at one core point before any claim. A clean negative here does not need RF=3.

## Definitions
- **Capacity** = highest ladder step with zero client errors, completed ≥ 99% of offered, and p99 ≤ 10 ms
  (CO-corrected). Completed count from server `ClientRequest` deltas on the node clock. Saturated throughput is a
  secondary number.
- **H(N)** = hardware scaling: throughput of N pinned independent single-threaded CPU jobs on the exact cpuset.
- **S(N)** = best non-TPC capacity at N vCPU: max over trunk HEAD, merge-base, `off`, and the tuned config grid.
- **Ê(N)** = [S(N) ÷ S(low)] ÷ [N ÷ low] ÷ [H(N) ÷ H(low)].
- **G(N)** = TPC-arm capacity ÷ S(N).

## Verdict (judged per workload; never "R or W")
- **SEDA limits scaling on this path:** Ê(top) ≤ 0.80, both rounds, both instances.
- **SEDA does not limit scaling:** Ê(top) ≥ 0.90.
- **TPC removes the limit:** Ê(top) ≤ 0.80 AND G(top) ≥ 1.15 AND G(top) ÷ G(low) ≥ 1.10, both rounds, both instances.
- **Constant gain, not scaling:** G ≥ 1.10 at both points and G(top) ÷ G(low) < 1.10 → reported as handoff removal.
- **No gain:** G(top) < 1.05.
- **Inconclusive:** every other region (Ê 0.80–0.90; G 1.05–1.15), named as such in advance.
- p99 at 80% of S(N) is co-primary but descriptive (the paper's claim was tail latency, not throughput).

## Fixed design
- **Box:** one `ccx63` (48 vCPU) Cassandra node; replicated on a second `ccx63` (Phase D). Core points = low / mid /
  top, each a **union of whole measured L3 groups** (c2c ×2), pre-registered once the layout is known (target
  ≈ 6–8 / 12–16 / 24–32), with SMT-sibling placement stated. NIC IRQs **and node-side RPS** on CPUs outside the
  cpuset; nodetool/sjk JVMs pinned to housekeeping CPUs. irqbalance off.
- **Baselines:** trunk HEAD pinned sha (Q1); merge-base `50ddce8455` (md5 af113a14…, the branch's base; Q2/Q3).
  Bridging cell HEAD vs merge-base at the top point: > 5% apart on R → TPC gains are stated as relative to a stale
  baseline (or the branch is rebased first). Branch jar rebuilt from a clean committed sha.
- **Tuned SEDA grid** (trunk HEAD, low and top points, capacity only, one round; whole grid published). Runs
  inside ONE restart per core point: `concurrent_reads`/`concurrent_writes` via `nodetool setconcurrency`;
  request pool via the `org.apache.cassandra.transport:type=Native-Transport-Requests` MBean (MaximumPoolSize);
  memtable shard count via the TrieMemtable `DefaultShardCount` MBean, then `nodetool flush` so the next memtable
  uses it. Each grid cell reads its values back before measuring. Phase 0 checks live-set ≡ startup-set (below).
  R: `native_transport_max_threads` ∈ {N, 2N, 128} × `concurrent_reads` ∈ {32, 2N}.
  W: `concurrent_writes` ∈ {N, 32, 8N} × memtable shard count ∈ {N, 4N}.
  The winner per point is "best SEDA", applied to merge-base and `off` too.
- **TPC arms:** R `inline` (`cql_inline_reads`); W `wpin` (write routing, one pinned shard per vCPU). These flags
  are read once at startup, so TPC arms restart. Netty loops default to 2 × processors; recorded per cell.
- **Branch arms:** per core point and workload, `off`+best-SEDA vs TPC, ABBA, 2 rounds. Merge-base (+best SEDA)
  once, top point only (Q3).
- **Connections:** fixed per vCPU across core points (8 per vCPU); sensitivity at the top point with 1 and 32 per
  vCPU. Explain the earlier 32-connection client-p99 artefact in Phase 0 before relying on any connection count.
- **Capacity search** (after one 60 s JIT warm-up per restart): a 45 s unthrottled closed-loop run gives saturated
  throughput X; then open-loop steps at 0.80 / 0.90 / 0.97 X (15 s settle + 45 s measured each; extended by one
  step at the boundary if the p99 bound falls outside the bracket). Phase B adds 40% and 80% steps for marginal
  CPU/op. **Adaptive window:** a step that fails the steady-state gate re-runs once with a 90 s window; if it fails
  again the cell is invalid. Basis for 45 s: earlier 45 s windows replicated within 0–1.5% round to round.
- **Workloads:** R = point reads, K=500k, memtable-resident, cl ONE. W = overwrite, readrate 0, K=500k,
  offheap_objects, periodic commitlog. Fill with `--pg sequence`. `--concurrency` removed (no-op in this build).
- **JVM:** JDK 17, G1, heap fixed across points (stated); one GC-sensitivity cell at the top point.

## Phases (rig-hours estimated)
- **0 — calibration (~0.75 h; node + 2 loadgens):** c2c ×2; H(N) on each candidate cpuset (minutes); NIC/RPS probe;
  loadgen ceiling with Cassandra unconfined on ~40 vCPU (fleet must deliver ≥ 1.25 × the largest confined capacity
  later measured; fleet size set from this); live-set vs startup-set equivalence (one R and one W grid value, within
  2%, else the grid uses restarts); observer overhead. The earlier 32-connection client-p99 artefact is timeboxed to
  15 min; unexplained → reported as an open threat and connection counts kept ≤ the clean setting.
- **A — trunk HEAD scaling (~1.6 h; full fleet):** R and W at low/mid/top; config grid at low and top (live-set);
  low point re-run at the end (must agree within 3%); bridging cell vs merge-base at top.
  **Gate after A:** Ê(top) ≥ 0.90 on both workloads → B shrinks to the top point plus a low anchor, one round, and
  C is dropped (early exit ≈ 2.5 h total).
- **B — branch arms (~2.7 h):** low and top; `off`+best SEDA vs TPC, R and W, ABBA ×2; merge-base at top once;
  40 / 80 / capacity steps.
- **C — sensitivity:** always (~0.6 h): R at top, best SEDA vs TPC at 1 and 32 connections per vCPU. Only if a
  positive verdict must survive them (+~0.5 h): `DURABLE=false` (W), GC sensitivity, flushed-sstable R, 90/10.
- **D — second instance (only for a positive "SEDA limits" / "TPC removes" verdict, ~1.5 h):** short Phase 0; the
  top and low headline cells from B, one ABBA round. A negative or constant-gain verdict is reported with
  single-instance replication stated as a threat.
- **Total ≈ 5.5 h** (≈ 7.5 h if positive; ≈ 2.5 h on early exit). Fleet ≈ ccx63 + ~8 × ccx43 ≈ 176 dedicated vCPU
  pending the Phase 0 ceiling (quota to confirm). Option (not default): R and W on two rigs in parallel, ~3.5 h
  wall, double quota.

## Deliverable
A report for the Cassandra community (`report.md`, then the venue the user picks: dev@ list / Jira / CEP
appendix). Register: declarative headings that name what was measured, no narrative, every claim traceable to a
raw artefact; negative results get the same report. Outline:
1. Question and the pre-registered rule (verbatim, dated, published before the run).
2. Setup, fully reproducible: hardware, software, configs, exact commands.
3. Method: workloads, arms, config grid, ladder, connections, metrics, validity gates.
4. Results: S(N), H(N), Ê(N), G(N) per workload; p99 and marginal CPU/op; mechanism counters. Every number from
   a committed script run on raw artefacts.
5. Threats to validity; what this does not show.
6. Appendix: environment manifest, raw-data index, scripts, the full config grid, the cell validity table
   (invalid cells and why).

## Data capture (per run, per arm, per step)
Everything lands in `results/<run>/<cell>/`; nothing is deleted on the rig before it is fetched.
- **Environment manifest** (per run, re-checked per arm): instance type and ID, `lscpu`, kernel, JDK build, full
  JVM command line, `cassandra.yaml` diff vs the shipped default, jar md5 + git sha (HEAD, merge-base, branch),
  stress jar md5 + git sha (committed and pushed), c2c layout ×2, H(N), cpuset, IRQ/RPS→CPU map, irqbalance, THP,
  netty loop count, loadgen count/type, chrony offsets.
- **Client** (each loadgen): HdrHistogram interval logs (mergeable) per step; errors/timeouts; per-core busy;
  achieved vs offered per process.
- **Server JVM:** utime+stime per window (node clock); per-thread CPU by pool (start/end of window); context
  switches; GC log (unified logging) → pause time/count in window; tpstats before/after (active, pending, blocked,
  dropped); `ClientRequest` Read/Write counts + latency histograms; memtable contended/uncontended puts; per-shard
  completed; `CqlInlineReads` and routing counters; flush/compaction events in window.
- **Server OS:** mpstat -P ALL (confinement and IRQ/RPS separation); softirq CPU on IRQ/RPS CPUs, reported as part
  of the cost; steal time.
- **Diagnosis (separate, unmeasured steps):** 6 jstacks and one async-profiler CPU + lock profile per arm at the top
  point. No `perf stat`, no in-window jstacks, no raw parquet.

## Validity gates (a failing cell is reported as invalid with the reason; never silently dropped)
- **Arm proof:** jar md5, flags, NTR MaxPoolSize, concurrent_reads/writes, DefaultShardCount match the arm; the
  arm's counters move (inline ≥ 99% of reads; routed ≥ 99% of writes; misrouted ≈ 0).
- **Load generation not the limit:** every loadgen ≤ 70% on its busiest core; fleet ceiling ≥ 1.25 × the cell.
- **Network path not the limit:** busiest IRQ/RPS CPU ≤ 70%.
- **Dataset state:** partitions = K after fill; R: 0 sstables, no flush or compaction in window; W: flushes counted
  and reported.
- **Confinement:** Cassandra's busy CPUs ⊆ cpuset; IRQ/RPS CPUs ∉ cpuset; steal < 1% everywhere.
- **Steady state:** at every measured step, per-second completed CV < 5% and first-half vs second-half mean within
  3%; one automatic 90 s re-run, then invalid.
- **Drift:** low point re-run after the top point agrees within 3%.
- **Replication:** both rounds for any verdict; both instances for a positive verdict (Phase D); > 5% round
  spread flagged.
- **Live-set grid:** values read back before measuring; Phase 0 equivalence within 2%, else restart-based grid.
- **GC:** pause time in window reported; > 1% of wall time flagged (above that, p99 is the pause).

## Work items
### Harness (local, no cloud)
- [ ] Completed-rate accounting from server counters; HDR interval logs instead of parquet; merge across loadgens.
- [ ] Multi-loadgen fleet (`tpc-lg1..N`), connections fixed per vCPU, rate split across loadgens × processes.
- [ ] Three trees on the node (HEAD, merge-base, branch), switched by `arm.sh`; config-grid arms; each arm proves
      its config.
- [ ] Node-side RPS + housekeeping-CPU pinning for probes; H(N) calibration job; capacity-search driver
      (closed-loop probe, bracket, adaptive re-run); live grid setter + read-back.
- [ ] `master.sh` per phase with the after-A gate, watchdog, verified teardown, abort dumps.
- [ ] Analysis script: raw artefacts → every table and number in the report; replayed on a dry-run dataset.
### Builds
- [x] Merge-base jar (`50ddce8455`, clean, md5 af113a14…, 0 TPC classes).
- [ ] Trunk HEAD jar at a pinned sha; branch jar from a clean committed sha.
- [ ] Stress `--no-ramp` committed and pushed (user OK needed).
### Cloud
- [ ] Quota for ~176 dedicated vCPU (or reduce the fleet and lower the ceiling rule to 1.15×).
- [ ] Phases 0 → A → (gate) → B → C → D, each from a frozen script copy; teardown verified after each.
### Report
- [ ] Rule published (dated) before Phase 0; `report.md`; ledger row in `../findings.md`.

## Implementation notes (method details fixed before any Phase 0 data on the target box; logged per the freeze rule)
- 2026-11-29 (revised after dry run dry2): capacity search runs on offered rate directly — start at the estimate,
  ×1.25 up while passing / ×0.8 down while failing, then bisect the pass/fail bracket to ≤ 4%. Not derived from an
  overload probe: in dry2, deep overload let Cassandra batch harder (74k/s on 1 vCPU vs ~30k latency-bounded), so
  rungs scaled from it all failed. Saturated throughput = a separate step at 1.5 × capacity (secondary number).
  Grid screening ranks configs by the latency bound (steps at 1.00× and 1.15× the default's capacity), not by
  overload throughput (which favoured a 2-thread pool with p99 ~300 ms in dry1g).
  Capacity = highest valid, steady, passing rung; its bracket is reported. Client latency from a lossless per-second
  HdrHistogram interval log (stress `--hdr-log`), not the raw parquet log, which drops events under load.
  Dataset gate uses real compactions (`TotalCompactionsCompleted`), not the executor's task count.
- 2026-12-01 (before any performance data on the target box; first ccx63 stopped in Phase 0 at the layout check):
  Hetzner ccx63 L3 groups are uneven per instance (first box: hk 0-11, then 12/8/6/4/6 vCPU; earlier boxes 4×8,
  4/12/12/4, 2/8/4/4/6/8). The harness's "equal groups" check was stricter than this plan, which asks only for
  unions of whole measured L3 groups near 6–8 / 12–16 / 24–32. Core points are now chosen by `pick_points`
  (drive.py): limits low ≥ 4, top ≤ 36, top/low ≥ 3; prefer nested low ⊆ mid ⊆ top, top/low ≈ 4, low ≈ 8, mid ≈
  geometric mean, fewer groups. H(N) is measured on the chosen sets, as before. c2c is re-run (≤ 4) until two
  consecutive runs agree and partition the CPUs.
- 2026-12-01 ~13:00Z (during Phase 0, before Phase A): loadgen NIC = 1 rx queue, RPS off → receive softirq on one
  core (lg2 cpu5: 56% irq+soft at ~83k reads/s per loadgen) → busiest-core gate (70%) tripped at ~70–73% across
  76k–230k offered, and capsearch treats gated steps as failures, so **Phase 0 low-point capacities are
  loadgen-limited (biased low)** — used only as search estimates, fleet sizing and the live≡startup check
  (both arms equally affected). Fix: drive.py sets RPS over all CPUs on every loadgen at the start of each phase
  (`lg_rps`); applies from Phase A. Phase A re-measures low from scratch. The report states this.
- 2026-12-01 15:47Z (Phase A, before any grid result was used): grid screening in restart mode had no JIT
  warm-up after each restart; it now runs capsearch's warm-up step (0.5× ref) before the 1.00×/1.15× steps.
- 2026-12-01 ~18:05Z (applies from Phase B; Phase A top cells already started): capsearch restarts the node
  (same arm, refill, live knobs re-applied, 0.5× warm-up) after a **deep-overload** step (GC > 5% of wall or
  completed < 90% of offered), and after the saturation step when marginal-CPU steps follow. Reason: A/top/R
  warm-up at 0.5× the linear estimate (726k) drove a cold 32-vCPU JVM into a GC spiral (61–65% GC, 8.4M queued
  requests) that a following step could inherit. S(N) = max over A and B non-TPC capacities, and B searches
  start at A's value and climb, so a low A/top value cannot bias the verdict low.
