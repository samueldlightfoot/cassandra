# Client latency gap — progress

- 2026-12-02: plan pre-registered (task_plan.md); desk analysis of diagC → findings.md. Not yet implemented or run.
- 2026-12-02: implemented in `../core-scaling/rig/` (shared rig): phase L in drive.py (`l_sets`, `l_stop`, `phaseL`;
  c2c loop factored into `l3_groups()`, `step(conns=)`), stats.py `client_internals` + Queued + node ss, lgstep.sh
  safepoint/gc log + per-thread CPU + ss, sample.sh ss, poll.spec Queued, `TREES` env in launch/deploy.
  Offline proof: bash -n / py_compile all; JDK 17 safepoint log parsed from a real local JVM; stats.summarize on a
  real diagC step (p99/completed unchanged: 15.36 ms / 292515) plus synthetic ss/thread/gc/Queued files (hand-checked
  sums, hottest thread 89%, new-thread bug found and fixed); `l_sets` on ccx63's real layout and four synthetic
  ccx43 layouts; `l_stop` on each rule; phaseL mocked end to end (3 warm + 8 arm steps, procs/conns as designed).
  Not proven offline: ss column layout and `/proc/<pid>/task` reading on Linux (the awk tolerates a State column).
- 2026-12-02 09:48–09:59Z: run cl1 (first launch attempt over mobile failed in upload; relaunched on wired). Stop
  rule at B1 (loadgen core 74%). Teardown verified 09:58:56; tpc-orch + key deleted; account empty. ≈ €0.45.
  Results → findings §Run cl1.
- 2026-12-02: cl2 pre-registered (task_plan §Run cl2); phase M + hlog_reduce/stats fixes implemented and tested offline (forced hdrh overrun → identical decode; B1 now flagged; phase M/L mocked).
- 2026-12-02 10:06–10:30Z: run cl2 complete, all 15 steps valid. Teardown verified 10:29:51; tpc-orch + key deleted;
  account empty. ≈ €0.9. Verdict → findings §Run cl2. Day's spend for this task ≈ €1.4.
- 2026-12-02: cl3 (mechanism) pre-registered (task_plan §Run cl3).
- 2026-12-02: cl3 implemented: phase N, sample.sh/lgstep.sh capture + schedstat + nstat + ss -ti, cqlpcap.py (fixture: Cassandra's own v5 encoder frames cut into TCP segments, mid-frame start, retransmits → exact match), pcap_report.py, stats sched/nstat (hand-checked). Branch jar rebuilt at a14c7d83c7.
- 2026-12-02 10:41–10:52Z: run cl3 stopped by the baseline gate (host type differed: BogoMIPS 4792.8 + fsrm vs
  4393.8). Teardown verified 10:52:13; orch + key deleted; account empty. Results incl. pcaps → results/cl3/.
- Cost correction: Hetzner rounds each server's partial hour up to a full hour, so each launch of this 5 × ccx43 rig
  costs ≈ €2.3 however short: cl1 ≈ €2.3, cl2 ≈ €2.3, cl3 ≈ €2.3 (+ orchestrators ≈ €0.03) → ≈ €7 today, not ≈ €2.
- 2026-12-02: cl3 offline: pcap_report on real cl3 captures works (61,880 pairs ≈ 6 conns × 3.4k/s × 3 s; v5; 0 kernel drops). Host guard + narrow ss dump added; cl3b pre-registered.
- 2026-12-02 11:59–12:34Z: run cl3b complete (host guard passed first try), 12/12 measured steps valid. Teardown
  verified 12:34:34; tpc-orch deleted 12:5xZ; account empty (servers and networks). ≈ €2.3. Results (pcaps, 644 MB)
  → results/cl3b/; pcap_report.json written. Verdicts → findings §Run cl3b: D1 spread (p99 too noisy), D2 no effect.
  My first wait loop failed silently (zsh didn't split `$O`); the run was unaffected. Day ≈ €9.3.
- 2026-12-02: net1 (platform vs server, direction) pre-registered (task_plan §Run net1); netecho.c, owd.py, phase E,
  hcap implemented and proven offline (containers, synthetic captures, mock). Not launched.
- 2026-12-02: net1 PARKED by user decision before launch (€0 spent): side question, not needed for TPC. Tooling kept ready.
