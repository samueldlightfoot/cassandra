# Client latency gap — where does the time outside Cassandra's timer go?

Pre-registered 2026-12-02, before any data. Parent: `../core-scaling/findings.md` §Outcome.

## Question
In core-scaling, client-measured latency was far above Cassandra's coordinator latency (server p99 0.04–0.18 ms) and
grew with connection count: at 8 vCPU / 290k reads/s, 64 connections gave p99 4.1 ms and 256 gave 15.4 ms. The same
unmeasured component set the capacity limit (p99 ≤ 10 ms). Is it in the **client** (stress JVM / driver), the
**network**, or the **server outside the timer** (socket → decode, NTR queue, response flush)?

## Already ruled out from existing data (`../core-scaling/results/diagC/`, findings.md here)
- Server NTR queue at 32 vCPU / 256 conns: pending ≤ 142 at 381k/s → ≤ 0.4 ms by Little's law, vs p50 6.3 ms.
- Server event loops: busiest thread 10–19% at every connection count. Steal 0.0% everywhere.

## Design (one rig, one tree, one config; only the client layout changes)
Node ccx43 (Cassandra on 8 vCPU of one L3 group + 4 hk CPUs, as core-scaling's low point), 4 × ccx43 loadgens,
trunk HEAD 2249e37b51 (core-scaling's jar), SEDA defaults, R, memtable-resident, 290k reads/s offered.

| Arm | Procs (per lg × 4) | Conns/proc | Total conns | Server sees |
|---|---|---|---|---|
| A | 2 × 4 = 8 | 32 | 256 | 256 conns, 290k/s |
| B | 8 × 4 = 32 | 8 | 256 | identical to A |
| C | 2 × 4 = 8 | 8 | 64 | 64 conns, 290k/s |
| D | 8 × 4 = 32 | 2 | 64 | identical to C |

Order: warm (ramped 48k → 97k → 145k), A, B, C, D, A, B, C, D. 15 s settle + 45 s measured per step.
A and B differ only on the client: if B loses A's excess, the cause is client-side.

### Instrumentation added (every arm)
- Server: `type=Client,name=Queued` (NTR queue time: decode → start) p99 + count, added to `poll.spec`.
- Both ends, every second: `ss -tin` on :9042 sockets — summed Recv-Q / Send-Q. Server Recv-Q > 0 = requests unread
  by the server; loadgen Recv-Q > 0 = responses unread by the client; Send-Q growth = unacked on the wire.
- Loadgens: per-thread CPU of each stress JVM (start/end `/proc/<pid>/task/*/stat`, like the node sampler) — a single
  hot thread that migrates across cores hides in per-core mpstat (core-scaling saw "26%" max core).
- Stress JVMs: `-Xlog:gc*,safepoint` → total and max pause per process in the measured window.

## Verdict rules (fixed now)
Excess(X) = p99(X) − p99(C), per repeat.
1. **Reproduction gate** (after the first A, checked by drive.py): p99(A) ≥ 10 ms and p99(C) ≤ 5 ms. If A fails, stop
   and tear down: "not reproduced on a 4-loadgen rig" is the result.
2. **Client-side** if Excess(B) ≤ 0.25 × Excess(A) in both repeats.
   **Server/network-side** if Excess(B) ≥ 0.75 × Excess(A) in both repeats. Otherwise **mixed**.
3. Attribution inside the verdict, by the ss and thread evidence: server Recv-Q → server ingress; loadgen Recv-Q →
   client not reading; a stress thread ≥ 90% busy or GC/safepoint pauses ≥ 1% of the window → client CPU/GC.
4. Noise check: each arm's two repeats within 20% of p99 or the arm is reported as unstable (no verdict from it).

## Cost controls (`~/repos/agent-common/rig/cloud.md` §Cost discipline)
5 × ccx43 + cpx22 ≈ €2.3/h. Expected ≈ 45 min → ≈ €2. **Watchdog 75 min (hard teardown). Budget cap €4.**
Any failure tears down; no fixing on the live rig. Gate 1 is the pilot: it decides within ~20 min of provisioning.

## Steps
- [x] drive.py: phase `L` (arms, ramped warm, stop rules `l_stop`, CPU sets `l_sets`); stats.py: Queued, ss, thread, GC summaries
- [x] lgstep.sh: safepoint/gc log (`STRESS_JVM_OPTS` via the deploy wrapper), per-thread CPU, ss sampler; node sample.sh: ss sampler; poll.spec: Queued
- [x] Offline proof: `bash -n`, `py_compile`, stats on a fixture built from real diagC files plus synthetic ss/gc files
- [x] Launch (cl1, stopped at B1 by rule): `CASS_TYPE=ccx43 LG_TYPE=ccx43 LG_START=4 PHASES=L TREES=head WATCHDOG=4500 rig/launch.sh cl1`; afterwards delete tpc-orch + its key
- [ ] Verdict → findings.md; ledger row in `../findings.md`

## Run cl2 — connection count below saturation (pre-registered 2026-12-02, after cl1, before any cl2 data)
cl1 showed the low-point backlog in the server's socket queues, but at 95% server CPU. Question: does connection count
still cost latency when the server is **not** saturated? (Core-scaling's 32-vCPU case: 55% busy, p50 6.3 ms at 256.)

Same rig and jar as cl1; phase `M`: 8 stress procs (2 per loadgen) throughout; connections per proc 8 / 32 / 128 →
**64 / 256 / 1024 total**; offered **145k and 220k** reads/s (cl1: 145k at 64 conns → p99 0.86 ms; knee ≈ 290k+).
Order: ramped warm (48k → 97k → 145k), then for rep 1, 2: 145k × (64, 256, 1024), 220k × (64, 256, 1024).

**Stop rules (code, `m_stop`):** any invalid step (incl. a stress process without a result) or overload; first
145k/64 step p99 > 2 ms ("baseline differs").

**Verdict, per rate:**
- **Connection cost below saturation** at N connections if p99(N) ≥ 2 × p99(64) and p99(N) − p99(64) ≥ 1 ms in both
  reps. Attributed to the server's socket handling if its summed Recv-Q or Send-Q is ≥ 3× the 64-conn step's and the
  client shows no hot thread (≥ 90%) or STW ≥ 1%; to the client if the reverse.
- **Saturation-only** if neither 256 nor 1024 meets the rule at either rate.
- Repeats of a cell more than 30% apart in p99 → that cell is reported unstable, no verdict from it.

**Cost:** 5 × ccx43 + cpx22 ≈ €2.3/h; ≈ 25 min → ≈ €1. Watchdog 3600 s. Launch:
`CASS_TYPE=ccx43 LG_TYPE=ccx43 LG_START=4 PHASES=M TREES=head WATCHDOG=3600 rig/launch.sh cl2`; then delete tpc-orch + key.

- [x] cl2 run 2026-12-02 → findings §Run cl2: connection cost below saturation at 220k/256 conns, server socket path.

Fixes before cl2: `hlog_reduce.py` decodes Java's auto-resized histograms that overrun hdrh's array (tested by forcing
the overrun on real Java payloads: identical count/max/p99); `stats.py` marks a step invalid when a stress process
left no result (B1 had silently used 31 of 32).

## Run cl3 — mechanism of the socket-path cost (pre-registered 2026-12-02, before any cl3 data)
cl2: at 220k reads/s on 8 vCPU, 256 vs 64 connections → p99 3.8 vs 1.1 ms, server CPU lower, backlog in the server's
socket queues. Where exactly does a request wait, and does arrival-thread execution (the branch's inline reads)
remove it?

Same rig as cl2 (ccx43 node, Cassandra on 8 vCPU, 4 × ccx43 loadgens, 8 stress procs, 220k offered). Phase `N`:
| Part | Tree / flags | Steps (after arm, fill, ramped warm) |
|---|---|---|
| 1 | head / seda (trunk) | c64, c256, c64, c256 |
| 2 | branch / seda (TPC flags off) | c64, c256, c64, c256 |
| 3 | branch / inline (`cql_inline_reads`: a read runs to completion on its event loop) | c64, c256, c64, c256 |

### New instruments (every step)
- **Wire timing, both ends:** a 3 s full-packet capture of 8 server connections (node) and 2 connections per loadgen,
  parsed offline (v5 frames → CQL envelopes, matched by connection + stream id): request→response time at the
  server NIC (**server residence**, includes socket queues) and at the client NIC (**wire RTT**). Client-internal time
  = client histogram − wire RTT; network = wire RTT − server residence.
- **Scheduler:** per-thread run-queue wait (`/proc/<pid>/task/*/schedstat`) for event loops and request threads.
- **TCP:** `nstat` deltas on node and loadgens (delayed ACKs, autocorking, segments per request), one `ss -tin` dump.

### Stop rules (code)
Invalid or overloaded step; part 1 first c64 p99 > 2 ms ("baseline differs"); part 1 first c256 p99 − c64 p99 < 1 ms
("not reproduced").

### Verdicts
- **D1 where (part 1):** the excess (256 − 64) of client p99 is attributed to the component (client-internal, network,
  server residence) whose p99 rises by ≥ 50% of it, in both repeats; else "spread".
- **D2 TPC (parts 2–3):** inline **removes** the connection cost if excess(inline) ≤ 0.5 × excess(branch seda) in both
  repeats, with branch seda reproducing it (excess ≥ 1 ms both repeats); **reduces** if ≤ 0.8×; else no effect.
- Scheduler/TCP counters are descriptive: they name candidates for the next causal test, not a verdict.

**Cost:** ≈ 40 min → ≈ €1.6; watchdog 4200 s. Head + branch trees (branch jar rebuilt so its SHA matches HEAD).

### cl3 relaunch (cl3b) — changes after the cl3 stop, before any cl3b data
Design, stop rules and verdicts unchanged. Added: `HOST_BOGOMIPS=4393` (node re-created until its host matches cl1/cl2,
max 4 nodes, before loadgens exist); `ss -ti` detail limited to the captured connections. Launch:
`CASS_TYPE=ccx43 LG_TYPE=ccx43 LG_START=4 PHASES=N TREES="head branch" HOST_BOGOMIPS=4393 WATCHDOG=4200 rig/launch.sh cl3b`.
Cost (billing rounds up to whole hours): 5 × ccx43 × 1 h ≈ €2.3, + €0.45 per rejected node (worst case ≈ €3.6).

## Out of scope (noted)
Server CPU per read +46% at 32 vCPU when connections go 32 → 256 (event-loop CPU 2.9 → 5.8 cores): a real server
cost of connections, relevant to TPC, but a separate question from where the latency goes.
