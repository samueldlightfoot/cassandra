# Progress — Core scaling

- 2026-11-29: plan written (task_plan.md), pre-registered verdict fixed before code; not approved; no harness changes yet.
- 2026-11-29: user approved; deliverable = community report. Added Deliverable / Data capture / Validity gates
  sections to task_plan. Fable critique of the plan running. Trunk worktree `../cassandra-trunk-base` at
  `50ddce8455` (accord submodule inited), `ant jar` (JDK 17.0.10, same as branch) building.
- Found: branch jar on the rigs is `03440cb841-dirty` → rebuild branch from a clean committed sha for this run.
- Open for the report: stress tool `--no-ramp` change is uncommitted on `no-ramp-flag` in
  ~/repos/cassandra-easy-stress → must be committed + pushed (user OK) so the run is reproducible.
- 2026-11-29: trunk jar built: sha 50ddce8455 (clean, no -dirty), JDK 17.0.10+11, md5 af113a145c1f163161adfa4d4e9d13bb,
  0 TPC classes (ShardExecutors/MutationShardRouting/CqlShardRouter/ShardReads), commit is on apache/trunk lineage.
- 2026-11-29: Fable critique (7 blocking) adopted → task_plan rev 2 (≈18 rig-h, early exit ≈7 h). Awaiting user approval to freeze the rule, quota for ~176 dedicated vCPU, OK to push stress branch.
- 2026-11-29: rev 3 (user OK): live-set SEDA grid, 45 s adaptive capacity search, conditional C/D → ≈5.5 h. Still needed: freeze the rule (user approval), quota ~176 dedicated vCPU, OK to push stress branch.
- 2026-11-29: verdict rule FROZEN (user). Stress --no-ramp committed 3f1afd6 on no-ramp-flag, pushed to fork (github.com/samueldlightfoot/cassandra-easy-stress); jar must be rebuilt from 3f1afd6 for the run.
- 2026-11-29: builds — HEAD 2249e37b51 md5 16a2d65a (0 TPC classes); branch 6469152ae1 md5 60ea547b (clean); stress 3f1afd6 md5 d2b8d103. Old dirty branch jar 6af5fcf8 survives only on tpc-orch (fetch with results).
- 2026-11-29: harness written (rig/: Poll.java+poll.spec, Jmx.java, arm/knob/cass/irq/sample/apply-conf, calib.c, lgstep.sh+pq_hist.py, stats.py, drive.py phases 0/A/B/C/S, master.sh, launch.sh, provision/deploy/teardown with network cs-net, verdict.py). stats.summarize passes a synthetic test. Dry-run launch (ccx23 node + ccx23 loadgen, phases 0+S, 2 h watchdog) blocked by the permission classifier — needs user OK.
- 2026-11-29: dry1 refused at provision: account Primary IP limit = 10 (i3 rig + orch held all 10, 2 per server). Fix: rig servers + orchestrator created --without-ipv6 (1 IP each) → max 10 servers total, i.e. orch + node + 8 loadgens. Dry run to relaunch after the i3 rig tears down (~12:10Z).
- 2026-11-29 dry runs: dry1b deploy (no /root/trees) → fixed; dry1c JVM start (no logs/ for -Xlog) → fixed + cass.sh
  fails fast; dry1d arm.sh died under set -e (cass.sh pid() returned 1 when the poller JVM was scanned last) → fixed;
  dry1e first step: duckdb API change AND the stress parquet collector DROPPED 13–15% of events (4096-slot queue,
  one writer thread) → biased latency sample. Replaced parquet with a new lossless `--hdr-log` per-second HdrHistogram
  interval log in the stress fork (commit 44773f3, local, not pushed) + hlog_reduce.py. Verified locally against
  trunk HEAD: total count identical to --hdr (70,989), percentiles equal at the same ticks (0.80/3.095 vs 0.80/3.10 ms).
  Every failed dry run tore down and verified.
- 2026-11-29 dry1f: pkill -f Poll.java killed its own ssh shell → '[P]oll.java'. dry1g (stopped by me at 15:15 after
  every phase-0 path had run; teardown verified): arm/proof, fill, step, gates, capsearch, adaptive 90 s re-run,
  startup override (ntr=2) and live knob (read back) all work. Fixed locally from it: probe escalation (the probe
  hadn't saturated: capacity was capped at the probe), bisection to ≤4% of saturation (ladder resolution was ±13%),
  stop climbing after a failed rung, compaction gate → TotalCompactionsCompleted (executor CompletedTasks counts
  no-op checks), sampler no longer calls nodetool in-window (+4% CPU/op seen), poller resolves MBean names every
  10 s (idle cost 163 vs 71 ticks/30 s with/without poller), DRY caps rungs at 3. Observations kept: on 1 vCPU,
  1 conn/vCPU = 39 µs/read vs 55 µs at 8 or 32; ntr=2 raises throughput (35k vs 30k) but p99 ~300 ms.
  dry2 launched 15:16Z (phases 0 + S, watchdog 3 h).
- 2026-11-29 dry2 (stopped): new-search motivation — overload 'saturated' 74k R / 46k W on 1 vCPU vs ~30k / ~10k latency-bounded → search on offered rate + latency-bound grid screen. dry3: new search OK (R cap 31.25k, sat 47k); observer ABBA: +3.7% CPU/op with sampler (32.4/32.5 vs 31.7/30.9), p99 unchanged — constant across arms, reported; died on one ssh rc=255 to the loadgen mid-step → sh() now retries 255 ×3 with uptime logged. dry4 launched.
- 2026-11-29: dry4 killed by dry1c's STALE WATCHDOG (16:06:42) — master.sh never cancelled its watchdog, and teardown matches rig names, so old timers delete the next run's servers. Killed all stale watchdogs (dry1f..dry4). Fix: master records watchdog pid + kills it on every exit (trap TERM/INT too); launch.sh refuses a second concurrent master and clears orphaned watchdogs. dry5 launched.
- 2026-11-29 dry5: clean through calibration, ceiling, observer ABBA, connections, low R (31.25k, = dry3's 31.25k on a
  different instance) and W (8.0k), R startup-equivalence (ntr=2: 39.4k). Failed at W startup arm cw=8: stage
  executors are created lazily, so MutationStage/ReadStage MBeans don't exist right after start → cr/cw overrides now
  verified after the fill (plus a cqlsh range read to create ReadStage). Teardown verified, watchdog cancelled.
- 2026-11-29 dry6: PHASE 0 CLEAN (first full pass). live≠startup for ntr (R 39.4k startup vs 31.7k live → grid uses restarts), W equal (11,363 both). Smoke: full R grid (restarts, stage-knob confirms, screen, 2 confirms) + W default OK; failed starting cw=1 (Cassandra minimum 2) → grid clamps cr/cw ≥ 2. Same-instance R default 31.25k (p0) vs 28.4k (smoke, +1 h) — watch drift gate at scale. Added SEED=<run> + phase I to resume from a prior Phase 0. dry7 = SEED dry6, phases I S.
- 2026-11-29 dry7 (seeded from dry6): seed/phase I works; full R grid OK (default 35.4k beat both confirms at 22.7k); W default 8.0k; clamped cw=2 started. Failed: fill under cw=2 held 480k/500k (fixed fill rate > throttled config's write capacity; would also hit the real run's cw=N cells) → fill re-writes all keys at half rate up to 3 passes. dry8 = SEED dry6, I S.
- 2026-11-29 dry8 (seeded dry6): fill retry works (throttled cw=2 configs: 459k → pass 2 at 10k/s → 500,016); full R and
  W grids OK (W best = cw=N, shards=4N); Phase B: branch seda R 28.5k ≈ head 28.4k; inline arm PROVEN (inline_frac
  1.000 vs seda 0.000), dry 1-vCPU capacity 35.6k vs 28.5k, CPU/op 29.6 vs 33.1 µs at 28.4k (plumbing only, not a
  result). Added arm-proof gates (inline ≥99%, routed ≥99%, misrouted ≈0, seda never inline) — were computed, not enforced.
- **BRANCH BUG FOUND:** the always-on async write path (StorageProxy.mutateAsync, ~:1089–1350) records mutationSize but
  NOT latency/timeouts/failures/unavailables to ClientRequest Write metrics (sync path does, :1037–1073). Operator-
  visible: write latency/timeouts read 0 on the branch. Harness now counts completed writes at the table
  (Table…keyvalue WriteLatency Count, ColumnFamilyStore.java:1532 — RF=1 single node = completed writes) and records
  the coordinator count alongside. Branch fix NOT made — needs user OK (code under test) + a test.

## Handoff 2026-11-29 21:00Z — harness validated on small boxes; full run not started
**Hetzner: nothing running.** tpc-orch + its `tpc-orch` key deleted; servers/networks/primary IPs empty; only
`mac-ed25519` key. All dry-run results fetched to `results/dry*/` (raw .hlog excluded). `launch.sh` recreates the
orchestrator (IPv4-only) next time.

**Validated end to end (dry1–dry8 on ccx23):** provision/deploy/teardown + watchdog cancel; Phase 0 fully (dry6);
read + write tuning grids with restarts (live≠startup for ntr); fill retry; branch seda / inline (proven 100% inline) /
wpin (proven: routed ≈ 100%, contended 0, misrouted 0) arms; merge-base arm; seeded resume (SEED=<run>, phase I).
**Not run:** Phase C cells (reuse validated capsearch with conns_per_vcpu); the after-A gate path (drive phaseA) —
only its building blocks ran (grid, capsearch, bridge arm). Fixes made after dry8 (table-level write count, arm-proof
gates) have not run yet → first real Phase 0 exercises them; watch the first W step's `completed` > 0.

**Decisions waiting for the user before the full run:**
1. Push stress fork commit 44773f3 (`--hdr-log`) to fork/no-ramp-flag (report reproducibility).
2. Quota/IP: account limit = 10 primary IPs → max orch + node + 8 loadgens; dedicated-vCPU quota unknown (~176
   needed at 8 × ccx43 + ccx63). Phase 0 on the big box measures the real loadgen need.
3. Branch bug (operator-visible): async write path doesn't record ClientRequest Write latency/timeouts/failures
   (StorageProxy.mutateAsync vs sync :1037–1073). Fix + test on tpc-migration? (changes the jar under test → rebuild
   + md5 before the run).

**Launch (after the decisions):**
`cd rig && RUN=full1 CASS_TYPE=ccx63 LG_TYPE=ccx43 LG_START=2 PHASES="0 A B C" WATCHDOG=36000 bash launch.sh full1`
Estimate ≈ 6.5 h (≈ 2.5 h early exit after A). Re-arm a watcher with stall detection; results → orch
/root/work/results/full1; after: fetch, verify teardown, delete tpc-orch + key, verify.

## 2026-11-30 — branch async-write metrics fix: committed 642f151cbe, jar md5 fc6aef62
- `StorageProxy.mutateAsync` now records mutate()'s coordinator write metrics (latency, per-CL latency, table
  coordinator latency, timeouts/failures/unavailables) from the outcome future; listener registered before the
  caller's, so counted before the client sees the result. dispatchMutations catches Throwable (mirrors mutate's finally).
- Tests: `ClientRequestMetricsTest.testWriteLatency` + `testWriteUnavailable` fail without the fix (0), pass with it;
  ClientRequestMetricsTest 8/8, NodeLocalConsistencyTest 4/4, NonBlockingWriteDispatchTest single-node pass;
  its 3-node case needs lo0 aliases 127.0.0.2/3 (sudo) — not yet run. Checkstyle: no hits in changed files
  (branch has pre-existing import-order errors elsewhere).
- Effect on the experiment: branch W arms now pay the same metric cost as trunk/sync, and `writes` is valid again.
  Harness keeps counting `table_writes` (works for every tree). Jar must be rebuilt → new md5 after commit.

## 2026-11-30 10:27Z — full1 launched
- Decisions (user): commit metrics fix (642f151cbe), push stress 44773f3 (pushed to fork/no-ramp-flag), quota "just try".
- Uplink from the Mac (mobile data) corrupts SSH uploads > ~1 MB ("message authentication code incorrect");
  downloads fine. Trees (sent earlier in the launch) arrived with correct md5s; the 117 MB stress jar could not.
  → stress jar built ON THE ORCH from the public commit 44773f3 (`./gradlew shadowJar`, JDK 17): md5 9adbb7a0
  (local build 97a00341 — gradle jars aren't byte-reproducible; provenance = commit SHA). jars.md5 hand-written
  with the same content launch.sh would write; master started with launch.sh's exact env line.
- jars: head 16a2d65a @2249e37b51, base af113a14 @50ddce8455, branch fc6aef62 @642f151cbe, stress 9adbb7a0 @44773f3.
- Orchestrator 65.109.236.216. Watch: first W step `completed` > 0 and `coordinator_count_rate` ≈ `completed`
  on branch arms (proves the fix live).
- 10:28Z full1 STOPPED at provision: ccx63 node created, both ccx43 loadgens refused — "dedicated core limit
  exceeded". So the account's dedicated-core limit is ≥ 48 and < 64. Rig auto-teardown verified. tpc-orch kept
  (holds trees + orch-built stress jar; relaunch needs no upload — start master with the same env line).
  Need: limit ≥ 176 (ccx63 + 8 × ccx43); request ~192 in the Hetzner console.
- 2026-11-30 ~11:00Z: user requested a dedicated-core limit raise from Hetzner (pending). Everything spun down:
  tpc-orch + its key deleted; servers/networks/primary IPs/volumes empty; only `mac-ed25519` key.
  **Relaunch:** launch.sh recreates the orch and uploads trees + stress jar (~550 MB). On a flaky/mobile uplink
  uploads > ~1 MB fail → either run from a good connection, or build the stress jar on the orch from 44773f3 as
  done today (see 10:27Z entry). Cost (live prices, hel1 gross): ccx63 €1.39/h, ccx43 €0.45/h → ~€21 likely,
  ≤ €35 full fleet, ~€8–13 on early exit.

## 2026-12-01 — full1 (limit raised)
- 11:35Z launch (upload OK after retries; all md5s match incl. stress 97a00341). 11:39Z Phase 0 stopped at the
  layout check: uneven L3 groups (hk 0-11 + 12/8/6/4/6), identical in both c2c runs → harness rule too strict.
  Raw: `results/full1-a1/`. Cost of the attempt ≈ €2.5.
- Fix: `pick_points` + c2c re-run until stable (task_plan implementation note 2026-12-01). On full1-a1's layout:
  low 8 (24-31), mid 14 (24-37), top 32 (12-37,42-47). 11:42Z relaunched (orch reused, rig re-synced, same env).
- Monitor note: zsh does not word-split `$O` → watcher must run under bash (scratchpad watch.sh).
- 13:12Z Phase 0 done (sets hk 0-7, low 40-47 (8), mid 8-23 (16), top 8-39 (32); live≠startup R 6%, W 5.5% →
  restart grid; fleet 7). 13:14Z Phase A started with 7 loadgens; RPS fix live (busiest lg core 72% → 40%).
- 13:25Z **Phase A corrupted by stale loadgen files**: step tags restart per phase (s0001…), lg1/lg2 /root/out
  still held Phase 0's `_2.._4` files for the same tags (Phase 0 ran up to 4 procs/lg) → merged into Phase A
  steps → "server window has 0 samples", client p99 8–45 s, passing steps failed → capacity 166.6k although the
  250k saturation step passed (p99 3.45 ms). Phase 0 itself unaffected (first use of each tag).
  Fix: lgstep.sh removes `${TAG}_*`/`${TAG}.mpstat` before a step; tags carry the phase (`A0001`).
  Stopped master (SIGKILL, no teardown) + drive; cleared /root/out on all loadgens; old watchdog retired.
- 13:26Z resumed as **full1b**: SEED=full1, PHASES="I A B C", same node/layout/fleet. Corrupt Phase A steps stay
  in results/full1/A/ (not used).
- 13:27–13:29Z **rig torn down by my own action**: to retire full1's watchdog I ran `pkill -P <pid>; kill <pid>`.
  Killing its `sleep` lets the watchdog's bash run the next command — teardown.sh (full1/watchdog.log 13:29:19).
  full1b's Phase I then found the node gone → failed → its own teardown. Same bug in master.sh `unwatch` and
  launch.sh's orphan clean-up (likely the dry4 "stale watchdog" loss). Fix: `kill -9 -- -<pid>` (whole process
  group; the watchdog is a setsid session leader). Proven on the orch with a dummy: old method FIRED, new not.
- Results fetched (no .hlog): results/full1 (Phase 0 valid; A corrupt), full1b. Orch kept; nothing else running.
- Spend so far today ≈ €11 (full1-a1 €2.5, full1 P0 + 15 min A ≈ €8.5). Phase 0 must be re-run on a new node
  (layout is per instance).

## 2026-12-01 — full2 (fresh node) → full2b
- 13:48Z full2 launched from the orch (no upload). Phase 0 13:50–15:14Z: sets hk 0-3 (4), low 40-47 (8),
  mid 4-15+40-47 (20), top 16-47 (32); low default R 363k, W 120k (2 loadgens); live≡startup W ok (150.6k vs
  150.5k), R 2.5% apart → live_ok=false → restart grid. Fleet "need 15" (inflated by the overload ceiling step);
  Primary-IP limit capped it at 8 loadgens (as planned). RPS fix confirmed (busiest lg core 15–18% in Phase A).
- 15:17Z Phase A: low R default capacity 420k (8 lgs). Grid screening in restart mode measured a cold JVM at
  1.00× the default's capacity → backlog → every config failed (default config itself: 341k, p99 13 s).
  Fix: grid restart path runs the same warm-up step as capsearch (0.5× ref, 45 s). Other restart sites all go
  through capsearch (already warmed).
- 15:47Z stopped full2 (SIGKILL master, drive; stress/sampler killed; outputs cleared); 15:48Z resumed as
  **full2b** (SEED=full2, PHASES="I A B C"); old watchdog retired by process group (did not fire). 10 servers.
  Note: inner ssh calls in a `bash -s < script` swallow the script's stdin — use `ssh -n` or scp the script.
- 16:36Z **capacity noise**: same config (ntr128-cr32 = default) at low R measured 357k (15:58, default
  capsearch) and 415k (16:36, confirm) — 16% apart. Earlier aborted full2 A: 420k. Cause: p99 near the 10 ms
  bound swings 5–30 ms step to step; capsearch steps down on one failing step. Scaling verdict (A) likely still
  readable; TPC G ≥ 1.15 (B) at noise scale. User chose: **pause after Phase A** (rig kept) and decide B with data.
- Pause mechanism: drive.py `hold(ph)` waits while results/<run>/HOLD_<ph> exists (STOP file or 60 min → phase
  fails → teardown). Unit-tested locally (none/release/STOP/expiry). HOLD_B set on full2b at ~16:45Z.
- 17:49Z A/top/R/default: warm at 0.5× linear est (726k) → cold 32-vCPU JVM GC spiral (61–66% GC, 8.4M queued);
  backlog never clears while offered > ~175k, so every rung down to 305k would fail → no top capacity, and the
  top grid/confirms start from the same estimate. Fix: capsearch `recover()` (restart after deep overload;
  mock-simulated). Low results to that point: R best = default (ntr128/cr32) 415k; W best = cw 64 / 32 shards
  185k (+58% over default 117.6k).
- 18:03Z stopped full2b; resumed as **full2c** (SEED=full2, SEED_A=full2b: low-point grids reused — 93 ledger rows
  + raw A/low steps copied, marked seeded_from; everything else re-measured). HOLD_B set. 10 servers, 1 watchdog.
- 18:33Z stopped full2c Phase A (top point: client p50 6–8 ms vs server p99 0.1 ms). Diagnostic diagC (same rig):
  connection count drives the tail at both 8 and 32 vCPU (findings §Outcome). User: **stop the experiment**.
- 18:56Z teardown verified; watchdog retired; results archived (15 MB, no .hlog) and fetched; tpc-orch + key
  deleted; Hetzner empty (only mac-ed25519). Day's spend ≈ €35. Check loop + monitors cancelled.
- 2026-12-02: rev 4 drafted (task_plan top) from user decisions: 64 conns total, cliff capacity, reads low+top. Awaiting review before implementation.
- 2026-12-02: rev 4 FROZEN (user-approved). Offline build started.
- 2026-12-02: rev 4 built offline (phase Q, cliff search, verdict) and proven by replay + mock (task_plan §Revision 4 notes). Branch jar rebuilt at fork HEAD. Ready to launch q1.
- 2026-12-02 13:39Z: q1 launched. Host checks 1–2 read an empty BogoMIPS: the orchestrator could not ssh to the node
  because the `tpc-orch` ssh key from cl3b's orchestrator was never deleted, and launch.sh reused it. Two ccx63 nodes
  re-created for nothing (≈ €2.8). Fixed live: key re-registered from the new orchestrator and appended to node 3 →
  check 3 passed (4393.83). Fixed in rig for later runs: launch.sh always re-registers the key; provision.sh stops
  on an unreachable node instead of re-creating it.
- 2026-12-02 14:22Z: q1 STOPPED by the baseline rule after the first low search (capacity None). Causes: low cpuset
  3× slow in H(N) on this instance; search returned None when its confirm retest failed. Teardown verified 14:24:15;
  orch + tpc-orch key deleted; account empty (servers, networks; key list = mac only). Results 1.1 GB → results/q1/.
  Cost ≈ 3 × ccx63 (€4.2, two lost to the key fault) + 8 × ccx43 (€3.6) ≈ €7.8.
- 2026-12-02: q1 diagnosis corrected: CPU per read matched rev 3 (22.0 vs 21.6 µs), so the 'slow cpuset' (calib l2) claim is withdrawn; the cause is the search (overloaded start, no restart after backlogged rungs, retest gap).
- 2026-12-02: q1 fixes built and mocked (node CPU-evenness qualification, reference CPU gate, search: start below the edge, 3% repeat steps, restart after deep backlogs, continue below a failed confirm). task_plan §Revision 4 'Changes after q1'. Docker stopped again. Not launched.
- 2026-12-02 17:50–18:18Z: q2 stopped by the baseline rule (unscaled for the 6-vCPU low point the layout forced).
  Two nodes rejected on host type before loadgens. Teardown verified 18:18:23; orch + key deleted; account empty.
  ≈ €7.8 (3 × ccx63 + 8 × ccx43 + orch). Core-scaling question total ≈ €60 (rev 3 €35, client-gap €9.3, q1 €7.8, q2 €7.8).

## 2026-12-03 q3
- Rig: per-vCPU baseline/estimate/reference gate; verdict without H, renamed "inline reads gain grows with cores"; mock incl. q2 layout passes (task_plan "Changes after q2").
- First launch attempts failed: Mac on an IPv6-only hotspot (CLAT46), large ssh transfers broke ("Result too large"); on Wi-Fi rsync works, launch.sh unchanged.
- 09:32Z q3 launched (watchdog 3.5 h), provisioning.
- 09:36Z q3 STOPPED before any loadgen: all 4 ccx63 nodes on the 4800 BogoMIPS host type (want 4393). Teardown verified; orchestrator + tpc-orch key deleted 09:41Z. Cost ≈ 4 × €1.39 + orch ≈ €5.6 (question total ≈ €66). Host types seen 2026-12-02/03: 8 of 11 ccx63 on 4800.
- 10:29Z q4 STOPPED at the pilot: low trunk 249,000 / 230,651 / 230,651 (spread 1.08). Teardown verified, orchestrator + key deleted 10:40Z. ≈ €5.1 (question total ≈ €71). See findings §Run q4: p99-cap edge is the noise source.
- 10:45Z USER STOPPED core-scaling ("No, shut down all. This is not working."). Verified: Hetzner account empty (only mac-ed25519 key), no crons, no local containers. Rig changes since fork commit 107b142a38 not mirrored.
