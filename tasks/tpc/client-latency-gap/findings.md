# Client latency gap — findings

## Desk analysis of existing data (2026-12-02, `../core-scaling/results/diagC/`)
| Point | Conns total | Offered | p50 ms | p99 ms | server p99 ms | NTR pending max | busiest event loop |
|---|---|---|---|---|---|---|---|
| 32 vCPU | 32 | 381k | 0.39 | 0.71 | 0.04 | 93 | 10% |
| 32 vCPU | 256 | 381k | 6.34 | 14.9 | 0.05 | 142 | 11% |
| 32 vCPU | 1024 | 381k | 11.7 | 237 | 0.05 | 80 | 10% |
| 8 vCPU | 64 | 290k | 0.87 | 4.1 | 0.18 | 301 | 19% |
| 8 vCPU | 256 | 290k | 3.49 | 15.4 | 0.10 | 1617 | 17% |
- At 32 vCPU the NTR queue cannot explain the gap (≤ 0.4 ms by Little's law); event loops are mostly idle.
- At 8 vCPU / 256 conns the NTR queue peaked at 1617 (≤ 5.6 ms) — server queueing may contribute there; the
  Queued timer in this run measures it directly.
- In each diagC step, conns/proc changed with total conns (8 procs throughout), so client-side and server-side
  causes are confounded; arms A/B separate them.

## Run cl1 (2026-12-02) — stopped by a pre-registered rule at B1; indicative result: not the client
Rig 09:48–09:59Z (≈ €0.45): ccx43 node (Cassandra on 4-11, hk 0-3, one L3 group), 4 × ccx43 loadgens, trunk HEAD
jar 16a2d65a, stress 97a00341. Raw: `results/cl1/` (.hlog not kept).

| Step | Procs × conns | p50 | p99 | server p99 | node CPU | NTR wait (Little) | node Recv-Q / Send-Q (sum) | client Recv-Q | hottest client thread | client STW |
|---|---|---|---|---|---|---|---|---|---|---|
| warm 145k | 8 × 8 | 0.39 | 0.86 | 0.04 | 80% | 0.03 ms | 0.6 / 13 KB | 0.3 KB | 10% | 0.1% |
| A1 290k | 8 × 32 | 4.09 | 14.3 | 0.06 | 95% | 0.20 ms | 25 / 134 KB | 1.1 KB | 5% | 0.3% |
| B1 290k | 32 × 8 | 3.93 | 17.7 | 0.07 | 96% | 0.32 ms | 15 / 159 KB | 6.9 KB | 5% | 0.5% |

- **Reproduced:** A1 p99 14.3 ms (gate ≥ 10 ms) vs diagC's 15.4 ms on the larger rig.
- **Stopped at B1** (pre-registered rule): loadgen busiest core 74% > 70% (lg2 mean 65% with 8 JVMs per box). B1 also
  lost one of 32 processes' histograms (`hlog_reduce.py`: hdrh decode "Destination array overrun" — a reduce-tool
  bug to fix). No formal verdict from B.
- **Indicative, from the instrumentation (both steps):** the client is not where the time goes — client threads
  ≤ 5% of a CPU each, stop-the-world ≤ 0.5%, client Recv-Q ~1 KB (responses are read promptly), and spreading the
  same 256 connections over 4× the processes did not lower latency (B1 ≥ A1). The server holds the backlog
  **outside its request timer**: unread requests in its socket receive queues (~25 KB) and unacknowledged responses in
  its send queues (~134 KB, 10× the 145k warm step). The NTR queue is small (≈ 0.2 ms by Little's law).
- At 290k the 8-vCPU server is at 95% CPU, so this is a saturated server: event loops and request threads share 8
  CPUs, and socket reads/flushes wait. That explains the low point; it does not explain core-scaling's 32-vCPU case
  (server 55% busy, p50 6.3 ms at 256 conns).
- **Instrument note:** the `Client/Queued` timer (p99/mean) is not usable per step — its decaying reservoir carried
  fill-time samples (mean 337 ms at 48k/s, 4.7 ms at A1 vs 0.2 ms by Little). Use pending counts + Little's law.

## Run cl2 (2026-12-02) — verdict: connections cost latency below saturation, on the server's socket path
Rig 10:06–10:30Z (≈ €0.9): same shape, jar and CPU sets as cl1 (Cassandra 4-11, hk 0-3). Phase M, 8 stress procs
throughout, every step valid and steady, both repeats. Raw: `results/cl2/` (.hlog not kept).

| Rate | Conns | p99 rep1 / rep2 ms | p50 | node CPU | CPU µs/read | ctxsw/read | node Recv-Q / Send-Q | client hottest thread / STW |
|---|---|---|---|---|---|---|---|---|
| 145k | 64 | 0.84 / 0.86 | 0.37 | 76% | 38.5 | 1.36 | 0.4 / 13 KB | 11% / 0.13% |
| 145k | 256 | 0.70 / 0.70 | 0.35 | 78% | 40.2 | 1.44 | 0.7 / 30 KB | 6% / 0.17% |
| 145k | 1024 | 0.72 / 0.72 | 0.35 | 77% | 39.2 | 1.36 | 0.6 / 31 KB | 7% / 0.16% |
| 220k | 64 | 1.11 / 1.06 | 0.47 | 88% | 30.3 | 0.88 | 1.3 / 17 KB | 12% / 0.19% |
| 220k | 256 | 3.74 / 3.85 | 1.90 | 79% | 27.4 | 0.48 | 5.1 / 72 KB | 5% / 0.25% |
| 220k | 1024 | 6.73 / 4.17 | 1.74 | 81% | 28.1 | 0.46 | 6.0 / 85 KB | 6% / 0.28% |

Pre-registered verdict (task_plan §Run cl2):
- **145k: saturation-only** — no connection effect (256/1024 are slightly *better* than 64).
- **220k, 256 connections: connection cost below saturation** — p99 3.4× and +2.7 ms over 64 conns in both repeats
  (repeats 3% apart). **Attributed to the server's socket handling:** its summed Recv-Q 4× and Send-Q 4.3× the 64-conn
  step; the client has no hot thread (≤ 6%) and STW ≤ 0.3%.
- **220k, 1024:** repeats 47% apart → unstable, no verdict (both ≥ 4 ms).
- NTR queue wait stays ≤ 0.1 ms (Little) and server timer p99 ≤ 0.06 ms throughout: none of it is inside SEDA's
  request path.

Not pre-registered, but the strongest clue to the mechanism: at 220k, going 64 → 256 connections the server does
**less** work — CPU 88% → 79%, CPU per read −10%, context switches per read −45%, event-loop CPU 2.7 → 2.4 cores —
while latency quadruples. The server is not short of CPU; requests and responses wait longer in kernel socket
buffers between event-loop passes. Candidates (untested): per-connection batching/flush timing in the native
transport (Flusher), epoll wake-up coalescing across more sockets, or TCP ACK timing at ~860 req/s per connection.
Core-scaling's 32-vCPU case differs in one respect (CPU per read *rose* 46% with connections), so it may combine this
with a second cost.

## Run cl3 (2026-12-02) — stopped by the baseline gate: the node drew a different host type
Rig 10:41–10:52Z. First measured step (trunk, 64 conns, 220k): p99 6.27 ms vs 1.1 ms in cl2 → "baseline differs".
- **Cause: host type, not the design.** cl1, cl2 and core-scaling's ccx63 all ran on EPYC-Milan hosts with BogoMIPS
  4393.8 and no `erms`/`fsrm` flags; cl3's ccx43 had BogoMIPS 4792.8 with `erms fsrm`. On it Cassandra used 17% more
  CPU per read in every step (warm-ups included: 50.5 vs 39.1 µs at 145k), its request pool burned 5.2 vs 4.0 cores,
  the node ran at 99% CPU at 220k, and threads waited on the run queue (request pool 16.9 CPU-equivalents of wait,
  event loops 9.3). Steal 0%. The 220k operating point is saturated on this host type.
- **Instrument fault found:** the `ss -tin` dump (per-socket TCP info, run right after the capture) coincides with the
  only spike in the step (p99 63 ms in one second). It locks each socket; it must run outside the measured window.
- The captures worked: node 60k packets / loadgen 20k, 0 dropped by the kernel; schedstat and nstat files complete.

## Run cl3b (2026-12-02) — mechanism: most of the connection cost is outside both processes; inline reads don't remove it
Rig 11:59–12:34Z, all 12 measured steps valid. The first node passed the host guard (BogoMIPS 4393.84). Baseline
trunk c64 p99 1.96 / 1.76 ms vs 1.1 in cl2 (gate ≤ 2 passed narrowly; the capture + schedstat instruments are the
likely cost, untested).

Client p99 (ms), 220k reads/s, 8 vCPU:
| Tree | c64 r1 | c256 r1 | c64 r2 | c256 r2 | excess r1 / r2 |
|---|---|---|---|---|---|
| trunk (head) | 1.96 | 5.85 | 1.76 | 5.09 | 3.89 / 3.33 |
| branch, SEDA | 1.96 | 5.46 | 1.86 | 4.89 | 3.50 / 3.03 |
| branch, inline reads | 1.07 | 4.26 | 1.02 | 4.17 | 3.19 / 3.15 |

- **D2 (pre-registered): no effect.** Inline excess / SEDA excess = 0.91 and 1.04 (removes ≤ 0.5, reduces ≤ 0.8);
  SEDA reproduced the cost (≥ 1 ms both repeats). Inline still cuts c64 p99 45% (1.96 → 1.07) and CPU/read 18%
  (33.3 → 27.4 µs): it removes per-request server cost, not the per-connection cost.
- **D1 (pre-registered): "spread".** No component's p99 rise reached half the excess in both repeats (trunk server
  residence +3.86 then +1.43 ms vs halves 1.95 / 1.67). The capture p99s are too noisy to decide: 3 s on 4–8
  connections, and c64 server-residence p99 alone ranged 0.94–1.87 ms between repeats.
- **Descriptive (not pre-registered): the median says where.** p50 (ms), mean of the two repeats, c64 → c256:
  | Tree | client | wire RTT (client NIC) | server residence (server NIC) | between NICs (wire − server) |
  |---|---|---|---|---|
  | trunk | 0.58 → 2.43 | 0.38 → 2.32 | 0.28 → 0.81 | 0.10 → 1.51 |
  | branch SEDA | 0.60 → 2.23 | 0.40 → 2.14 | 0.33 → 0.86 | 0.07 → 1.27 |
  | branch inline | 0.40 → 1.67 | 0.26 → 1.50 | 0.15 → 0.65 | 0.11 → 0.85 |
  Client-internal time stays ≈ 0.1 ms. About a quarter to a third of the median rise is server residence
  (+0.5 ms: socket queues + event loop + flush); the rest is between the server's and the client's capture points:
  virtual NIC, hypervisor, network, and each kernel's receive path below tcpdump. It shrinks with the faster server
  (inline: +0.74 vs +1.42 ms), so it is not a fixed platform cost.
- **Packets per read rise 50%.** Node TCP segments per read, in / out: 0.66 / 0.65 at c64 → 0.99 / 0.93 at c256
  (≈ 290k → 420k packets/s). At 256 connections each carries ≈ 860 reads/s, one every 1.2 ms, so nothing coalesces:
  one segment per request and per response. Delayed ACKs 0, retransmits 0, pure ACKs ≈ 0 throughout.
- **Kernel smoothed RTT agrees in direction** (server sockets 0.3 → 1.7 ms, client 0.4 → 2.2 ms), but includes the
  peer's wait to piggy-back an ACK, which grows with the per-connection gap; supporting, not proof.
- **Scheduler:** event-loop run-queue wait per timeslice rises 63 → 210 µs (SEDA) and 45 → 300 µs (inline) while
  server CPU falls (93–95% → 87–89%; inline 80% → 75%) and context switches per read halve. Waiting runnable threads
  on a not-fully-busy cpuset means bursty wake-ups, consistent with packets arriving in batches.
- The narrowed `ss -ti` dump caused no spike this time.

**Where this leaves the program:** a client sees the connection cost mostly as packet-rate time between hosts, not as
Cassandra work; moving reads onto the event loop does not touch it. Comparisons must hold connections fixed (already
the rule). Next causal test, if pursued: the same request/response packet pattern with no Cassandra (2 × ccx43,
64 vs 256 connections at 220k/s, private vs public network) to separate the platform from the server's receive/send path.
