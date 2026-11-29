# Findings — Harden the write-routing result

## A1 — config-only control `a1` (2026-11-09): VERDICT — config explains the result
Box: L3 groups `0-9;10-25;26-31` (measured twice). Cassandra confined to 18-23, IRQs 0-9. Same workload/harness as
cloud-gate `p8` (RF=1 overwrite K=500k, offheap_objects, PROCS=2). Order off,shards4x,cw6,wpin,wpin,cw6,shards4x,off.
`shards4x` = off + `-Dcassandra.memtable.shard.count=24` (JMX DefaultShardCount=24 verified); `cw6` = off +
`concurrent_writes: 6` (MutationStage concurrency 6 verified). Teardown verified 15:28:09.

| (r1/r2) | p99 @150k | p99 @175k | capacity (260k offered) | CPU µs/write @cap | contended puts |
|---|---|---|---|---|---|
| off | 129/130 ms | 888/1353 ms (saturated) | 200k/197k | 30.2/31.5 | 14–16% |
| **shards4x** | **29/16 ms** | **129/72 ms** | **225k/219k** | **26.9/–** | 4–6% |
| cw6 | 294/615 ms | 3.2/3.8 s | 194k/195k | 30.2/– | 11–14% |
| wpin | 19/78 ms | 316/194 ms | 221k/224k | 28.8/28.3 | 0.0% |

- **Pre-registered A1 rule MET for shards4x:** capacity within 5% of wpin (225 vs 221; 219 vs 224 = −2.6%) AND p99
  within 2× of wpin at 150k and 175k in both rounds (better at 175k). → **The p8 write win is mostly a mis-sized
  default: TrieMemtable shard count = cores is too few for 32 concurrent writers.** 4× shards removes the ceiling
  with no routing, no new threads, no hop.
- Residual 4–6% contended puts with 24 shards costs nothing measurable; routing's 0% buys no extra capacity here.
- cw6 (fewer writers) is worse than off: contention barely falls (11–14%) and throughput is starved.
- wpin's tail varies by box: 175k p99 30/60 ms in p8 vs 316/194 ms here (same config, different instance/layout).
- Untested variants: shard counts other than 24; shards4x at 12 cores; RF=3.

## Implications
- Upstream candidate (small, low-risk): raise the TrieMemtable default shard count (e.g. a multiple of cores, or
  sized against concurrent_writes) — needs its own sweep (8/12/24/48 shards) + read/flush cost check (more shards =
  more, smaller tries; flush and read merge cost).
- TPC write routing's case on this workload shrinks to "equal to a config change". Data ownership is now ~unpaid on
  both reads (cloud gate) and writes (here) on single-node RF=1. What remains measured: run-to-completion on reads.
