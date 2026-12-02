# TPC program — results ledger

One row per measured experiment, newest first. Verdicts are the pre-registered ones; detail in the linked folder.

| Date | Experiment | Rig | Verdict | Where |
|---|---|---|---|---|
| 2026-12-02 | Client latency gap: client vs server outside the timer (8 vCPU) | ccx43 + 4×ccx43 | Not the client (threads ≤ 6%, STW ≤ 0.5%). Below saturation (220k), 256 vs 64 conns: p99 3.8 vs 1.1 ms with server CPU *lower*; backlog in the server's socket queues (4×), not SEDA (NTR wait ≤ 0.1 ms). 145k: no effect | `client-latency-gap/` §Run cl2 |
| 2026-12-02 | Client latency gap: mechanism (pcap both ends) + inline reads (8 vCPU) | ccx43 + 4×ccx43 | 256 vs 64 conns at 220k: +3.3–3.9 ms p99 on trunk, branch SEDA and inline alike (inline: no effect on the excess; c64 p99 −45%, CPU/read −18%). Median rise: client ≈ 0, server NIC-to-NIC +0.5 ms, between NICs +0.7–1.4 ms; segments/read 0.65 → 1.0 each way | `client-latency-gap/` §Run cl3b |
| 2026-12-01 | Core scaling 8→32 vCPU, trunk HEAD (stopped before verdict) | ccx63 + 8×ccx43 | No verdict: the design's 8 connections/vCPU confounds — 256 connections give p99 ≈ 15 ms at 8 and 32 vCPU alike (server p99 ≤ 0.2 ms). Valid: low-point tuned writes +58% (cw64/32 shards); reads best at defaults; 354k vs 415k repeat gap is a method artifact (flat p99 curve, no retest, cold warm-up), not rig noise | `core-scaling/` §Outcome |
| 2026-11-29 | R1 request-pool size control | 3×ccx23 RF=3 | Pool is not the cap (512/1024 threads make sync worse). R1 capacity gain +14–17% by latency bound (not ≥ +50%); below knee CPU/read −14…−19%, p99 −50…−55%; LOCAL_ONE neutral | `i3-read-chain/` §8 |
| 2026-11-13 | R1 async coordinator reads vs sync | 3×ccx23 RF=3, 3 vCPU/node | QUORUM pass: CPU/read −4…−9%, p99 −55…−70% below knee; capacity claim overstated (rate was offered, not completed — corrected in §8). LOCAL_ONE CPU-neutral, one p99 miss (+0.27 ms) | `i3-read-chain/` §7 |
| 2026-11-11 | Inline reads at RF=3 | 3×ccx23 RF=3 LOCAL_ONE | Lever generalises (memtable + flushed); proceed to R1 | `inline-reads-rf3/` |
| 2026-11-09 | Write routing vs config-only control | ccx53, 6 vCPU, RF=1 | 24 memtable shards matches routing (capacity, p99) → write win is a mis-sized default, not TPC | `write-routing-hardening/` A1 |
| 2026-11-09 | Writes under load (`p8`) | ccx53, 6 vCPU, RF=1 | Routing beats off: p99 −70…−98% at ≥80% knee, capacity +11–12%, contended puts → 0 | `cloud-locality-gate/` §Phase 7 |
| 2026-11-08 | Hop elimination: inline reads on event loop (`p6b`, `p7`) | ccx53, 6 vCPU, RF=1 | CPU/read −16–29%, p99 −36–49%, throughput +3–4%; p999 unchanged (GC) | `seda-inline-reads/`, `cloud-locality-gate/` |
| 2026-11-08 | Read data ownership / locality gate | ccx53, multi-L3 | STOP: placing a read on its data's chiplet gains nothing; handoffs dominate | `cloud-locality-gate/` §VERDICT |
| 2026-07-15 | Tier 0/1: alloc gap, loaded tail (small box) | bare metal 6c | Gap is non-future allocation; write-only can't be CPU-bound on owned HW → pivot to reads | `planning/phase-4-poc/increments/tpc-alloc-gap`, `tpc-tier1-loaded-tail` |
| 2026-07-14 | TPC CPU parity | bare metal 6c | Two small fixes closed 76% of +6pp gap → parity with trunk | `planning/phase-4-poc/increments/tpc-cpu-parity` |

## Cross-cutting conclusions so far
- Client connection count dominates the client-side tail at high rates (256 vs 64 connections: p99 4 → 15 ms at
  the same rate and cores, server p99 unchanged); every cross-configuration comparison must fix it.
- The removable cost is thread handoffs, not data placement (reads and writes, single node).
- What has paid: run-to-completion on the event loop (reads) and the async coordinator (QUORUM). Data ownership
  has not paid on either path once a config control is applied.
