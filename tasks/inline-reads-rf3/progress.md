# Progress — Inline reads at RF=3

- 2026-11-09 — Plan written; awaiting user OK.
- User approved; Phase 1 code written:
  - `CqlShardRouter.resolve(..., inline)`: inline reads drop the RF=1 rule and instead require this node to be a full
    replica of the key (placements lookup); whole-read ingress routing keeps RF=1.
  - `AbstractReadExecutor.getReadExecutor`: on an inline thread at CL ONE/LOCAL_ONE → NeverSpeculating executor with
    contacts = [local replica] (bypasses snitch order and ALWAYS speculation); otherwise tripwire `CqlInlineReadNotLocal`.
    Other CLs (reads nested in the request, e.g. auth miss) keep their normal plan.
  - `ShardReads.isInline()` / `markInlineNotLocal()`; docs updated (class doc, CQL_INLINE_READS).
  - `ant jar` clean (16:27). CqlInlineReadTest: single-node rf3 assertion flipped (a full replica inlines at any RF);
    new 3-node test `inlineReadsAtRf3ReadOnlyTheLocalReplica` (whitelist node1, ALWAYS-speculation table, READ_REQ
    count from node1 must be 0 at ONE and >0 at QUORUM, tripwire 0). Running.
- macOS loopback aliases 127.0.0.2/3 needed for the 3-node dtest (user ran sudo ifconfig in their own terminal; `!` can't sudo).
- CqlInlineReadTest 2/2 PASS (fresh XML 17:00): single-node + 3-node RF=3 (0 READ_REQ from node1 at ONE, >0 at QUORUM, tripwire 0).
- Mutation check: local-pin branch disabled → RF=3 test FAILS "expected:<0> but was:<200>" (ALWAYS speculation sends a
  second read). Source restored from backup; jar rebuilt; class verified to contain markInlineNotLocal.
- Regression dtests (CqlInlineRead, CqlIngressReadRouting, ShardRoutedLocalRead) + checkstyle running.
- Phase 2 harness written in rig/: provision.sh (tpc-c1..3 ccx33 + tpc-loadgen ccx43 = 40 vCPU), deploy.sh (rsync
  retries, seed = c1), arm3.sh (rolling restart into an arm, c1 first), sweep3.sh (RF=3 fill, optional FLUSH, CL env,
  PROCS; per step: parquet latency, cluster JVM CPU per coordinator read, thread switches per read, inline counters
  per node, loadgen max-core busy), teardown.sh (4 servers + net, positive verify). apply-conf.sh takes a seed arg.
- Regression (fresh XML, `...Testnull`): CqlInlineReadTest 2/2, CqlIngressReadRoutingTest 1/1, ShardRoutedLocalReadTest 1/1
  PASS (17:03–17:04). Checkstyle: only the 3 known pre-existing ImportOrder errors in untouched files.
- Provision + deploy of the 3-node rig launched.
- Rig up: c1 89.167.71.178/10.0.0.4 (seed), c2 89.167.47.166/10.0.0.5, c3 65.109.7.100/10.0.0.2, loadgen
  2.29.137.175/10.0.0.3. L3 groups (twice each): c1 0-5|6-7, c2 0-7 (one), c3 0-3|4-7. Cassandra 4 vCPU: c1 0-3
  (IRQ 6-7), c2 0-3 (IRQ 4-7, same L3 — unavoidable), c3 4-7 (IRQ 0-3) — rig/nodes-setup.sh. Ring 3×UN.
- Smoke inline (K=100k, 50k): inline fired on all nodes, sum = coordinator reads (100% inline), NotLocal 0, p99 0.73 ms.
- Harness fix: CPU window included stress start-up → 172 µs/read; now opens after start-up and closes inside the
  load (MEAS 45, window ~25 s) → off 90.6 µs/read at 50k. Loadgen busiest core 47% at 50k — watch for a client ceiling.
- Knee probe off C1 (K=500k, PROCS=2, 100–400k) running.
- Knee probe off C1 (`knee-off-c1`, PROCS=2, 8 conns/host): client-bound — loadgen CPU 5 79% softirq (single-queue
  NIC), p50 7.9 ms at 200k with the cluster at 8.9/12 cores. Cassandra saturates ~300–400k (11.8–11.9 cores).
- Loadgen RPS on (rps_cpus ffff, flow tables 32768): 200k p50 7.85 → 0.65 ms, p99 15.5 → 4.2 ms; Cassandra knee ~300k
  (11.8 cores); loadgen still 78–82% avg CPU (vs ≤43%/core single-node) — likely 48 connections (8/host × 3 × 2 procs).
- CONNS=3 probe HUNG (ABORT after a 3934 s "window": a probe/ssh stalled ~65 min while the rig billed). User asked for
  teardown → **TEARDOWN VERIFIED 22:17:13**.
- Not yet run: C1/C2/C3 A/B. Next session: fix loadgen headroom first (RPS in cloud-init-loadgen; fewer conns; or
  3 vCPU/node), add a per-step timeout to sweep3.sh so a stalled probe aborts instead of billing.

## 2026-11-10 — Phase 2 retry
- Rig reshaped for client headroom: 3 × ccx23 (Cassandra on 3 vCPU, IRQs on the 4th, 8 GB heap, 2 GiB memtables) +
  ccx53 loadgen (32 vCPU). sweep3.sh: RPS set on the loadgen NIC each sweep; stress runs under remote `timeout`, node
  probes under a perl-alarm timeout (120 s). New ab3.sh (interleaved arms); nodes-setup.sh takes per-node specs.
- Rig up: c1 65.109.7.100/10.0.0.3 (seed), c2 89.167.71.178/10.0.0.4, c3 2.29.137.175/10.0.0.5, loadgen
  89.167.47.166/10.0.0.2 (ccx53). All rebooted during deploy (retries handled it). L3 (twice): c1 0-3, c2 0-3,
  c3 0-1|2-3. Cassandra 1-3 + IRQ 0 on every node (on c3 Cassandra spans both groups — disclosed). Ring 3×UN, 8 GB heap.
- Knee probe off (`knee4-off`, PROCS=3, 100/175/250/325k) running.
- Knee probe (`knee4-off`) exposed two harness faults, both fixed before the A/B:
  1. CPU window/read count from the Mac via nodetool sjk (~5 s/probe) were misaligned: 10.1 "cores" on 9 vCPU and
     "delivered" 15% below the client's own log. → each node samples its own JVM ticks with its own clock (win.sh);
     throughput = client-completed rate from parquet. Validated: rate 100,001 / 249,999 at 100k / 250k offered;
     8.66–8.79 cores of 9 at 250k.
  2. Random 72 s fill overwrote each key ~14× and tripped a flush (1 SSTable + memtable; 997k partition estimate) →
     `--pg sequence` fill, ~1.5 passes: 500,015 partitions, 0 SSTables.
- Loadgen stress jar was found truncated (41/117 MB, after the boot reboot) → re-copied with checksum + sync;
  deploy.sh now verifies the md5.
- Knee (off, C1): ~250k (8.66/9 cores, p99 9 ms, loadgen 51% avg — client headroom confirmed).
- A/B chain launched from frozen scratchpad/rf3-ab/run.sh: C1 (125/200/240k + 300k), C2 FLUSH (125/175/225k + 300k),
  both off,inline,inline,off; C3 QUORUM off (60/100/130k); teardown chained.
- 10:19–10:41 C1 off-r1 + inline-r1 completed (findings §C1 round 1 — provisional). inline-r2 and all of C2/C3
  ABORTED: stress completed 0 reads after clean restarts; loadgen logs lost at teardown (sweep3 doesn't save them).
  Fill at RF=3/LOCAL_ONE left nodes with 275k–450k of 500k partitions (dropped replica writes).
- **TEARDOWN VERIFIED 10:55:25.**
- Next: (1) fill at CL ALL + low rate, assert 500k partitions/node before measuring; (2) on ABORT, copy loadgen stress
  logs + node system.log tails into results before teardown; (3) re-run C1 2 rounds, then C2, C3.

## 2026-11-11 — Unattended re-run via orchestrator (user offline)
- Orchestrator `tpc-orch` cpx22 65.109.7.100 (cx22/cx23 unavailable in hel1), own SSH key registered as Hetzner key
  `tpc-orch`, holds the hcloud token + build tree + stress jar (md5 verified) under /root/work and /root/repos.
- Harness fixes: fill at CL ALL 30k/s with per-node partition assert (≥98% of K) else ABORT; abort dumps loadgen
  stress/fill logs + node system.log into the result dir; unattended-upgrades disabled in cloud-init; deploy verifies
  Cassandra + stress jar md5 (Linux/Mac); teardown verifies rig names only (orchestrator outlives the rig).
- master.sh (10:02:40Z): watchdog teardown at +4 h; provision → boot-id stable 3 min → deploy → c2c → cpuset 1-3/IRQ 0
  → ring 3 UN → smoke (inline on every node, NotLocal 0, else stop) → C1 ×2 → C2 ×2 → C3 (QUORUM off ×2) → teardown.
  Results land in /root/work/cassandra/tasks/inline-reads-rf3/results on tpc-orch; logs /root/{master,c1,c2,c3}.log.
- AFTER: fetch results, then delete tpc-orch and the `tpc-orch` SSH key (they hold the token).
- Attempt 1 (10:02): deploy.sh called its md5() helper before defining it → Linux fell through to a missing `md5`
  → rig torn down automatically (verified 10:08:20). Fixed, re-uploaded, relaunched 10:08:57.
- Attempt 2: provision → deploy OK; L3 one group 0-3 on all three nodes; cpuset 1-3/IRQ 0; ring 3 UN; CL ALL fill
  gave 100,015 partitions on every node; smoke inline on all nodes (≈1.9M inline reads), NotLocal 0, p99 1.14 ms @50k.
  **C1 started 10:18:53Z**, unattended from here. Mac-side job polls for MASTER DONE and pulls results + logs into
  results/orch-run/ (only if the laptop stays awake). Attempt-1 watchdog still armed for 14:02Z (harmless, earlier).

## 2026-11-11 — verdict run complete
- Orchestrator chain ran unattended 10:13–11:54Z: C1 ×2, C2 ×2, C3 ×2; all rc=0; tripwire 0 everywhere.
- Rig teardown verified by master (11:54Z). Then deleted tpc-orch + its `tpc-orch` SSH key; verified that no servers or networks remain, and only `mac-ed25519` key.
- Results fetched to results/orch-run/. Verdict written to findings.md: proceed to R1.
