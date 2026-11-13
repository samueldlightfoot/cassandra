# Findings — Inline read fast path on the native-transport event loop

## Summary
Running a non-blocking single-partition read to completion on the netty event loop that decoded it — instead of
handing it to the Native-Transport-Requests (NTR) pool and the read stage — cut Cassandra's CPU per read by
16–29% and p99 by 36–49% at 50–95% of capacity, and raised saturated throughput 3–4%. p999 did not change (GC).
This is **not** thread-per-core: there is no data partitioning, no pinning and no per-core runtime. It removes
SEDA's thread handoffs for requests that cannot block. The data-ownership half of thread-per-core, tested
separately, gained nothing (`tasks/tpc-cloud-locality-gate/findings.md` §VERDICT).

## Measured result (2026-11-08, run `p6b`)
Source: `tasks/tpc-cloud-locality-gate/results/p6b-500000-{off,inline}-r{1,2}/summary.txt`.

Conditions:
- Hetzner ccx53 (AMD EPYC-Milan, 32 vCPU), Cassandra confined with `taskset` to 6 vCPUs in one measured L3 group;
  JVM reports AvailableProcessors=6. Loadgen ccx43 on a private network, 8 client connections.
- Private NIC IRQ pinned to a different chiplet (the Enberg et al. IRQ configuration); irqbalance not running.
- Workload: easy-cass-stress KeyValue, read-only, 500k partitions (~95 MB) memtable-resident, RF=1, CL LOCAL_ONE.
- Same jar both arms; flag `cassandra.tpc.cql_inline_reads` toggled with a restart; order off, inline, inline, off.
- CPU = Cassandra JVM utime+stime from `/proc/<pid>/stat` over the load window ÷ reads served (exact; no sampling,
  no PMU). Latency = per-request client log (CO-corrected), first 3 s trimmed.
- Inline fired on 100% of reads (`CqlInlineReads` = `ShardLocalReadOwnerInline` = reads served).

| metric (round 1 / round 2) | offered | off (SEDA) | inline | change |
|---|---|---|---|---|
| CPU per read | 125k/s (~37% of capacity) | 38.3 / 38.6 µs | 27.4 / 27.2 µs | −29% |
| | 200k/s (~60%) | 27.4 / 27.6 µs | 22.0 / 21.8 µs | −20% |
| | 240k/s (~70%) | 23.8 / 24.0 µs | 20.0 / 20.0 µs | −16% |
| p99 | 125k/s | 2.63 / 2.49 ms | 1.84 / 1.43 ms | −36% |
| | 200k/s | 4.70 / 4.85 ms | 2.42 / 2.44 ms | −49% |
| | 240k/s | 7.96 / 8.42 ms | 4.49 / 4.67 ms | −44% |
| p50 | 240k/s | 1.13 / 1.18 ms | 0.85 / 0.89 ms | −25% |
| p999 | 200k/s | 14.9 / 18.8 ms | 17.5 / 14.1 ms | ≈ (young-gen GC) |
| saturated throughput | 2 × 200k/s offered | 332k / 335k | 348k / 340k | +3–4% |

**Replicated** (run `p7`, a different instance, Cassandra on 6 vCPUs split 3+3 across two L3 groups): CPU per read
39.3/40.8 → 29.1/28.4 µs at 125k, 28.2/28.4 → 22.8/22.5 µs at 200k, 24.1/24.5 → 20.6/21.0 µs at 240k; p99
2.7/3.1 → 2.0/1.9, 6.0/7.1 → 3.2/2.4, 11.3/29.9 → 6.1/5.8 ms; capacity 330k/331k → 343k/353k.

Earlier light-load runs (unconfined, 32 connections, `hop-*`) pointed the same way but are not used: client-side
queueing with 32 connections and unreliable in-guest PMU counters confounded them (findings in the gate task).

## Mechanism
- A SEDA read crosses threads: event loop → NTR worker → (read stage, often inline via
  `maybeExecuteImmediately`) → response flush back on the event loop. Each handoff to an idle pool thread costs a
  wake-up (futex, scheduler, cache refill on the new core).
- The saving shrinks with load (−29% → −16% → +3–4% at saturation): at saturation pool threads rarely park, so
  handoffs are cheap; at moderate load almost every handoff wakes a parked thread. This matches Enberg, Rao &
  Tarkoma (ANCS'19) §V item 1 — "request steering = thread wake-ups" — and our planning note C2
  (`tasks/tpc-migration-planning/findings-tpc-paper.md`).
- Production clusters run below saturation most of the time, which is where the saving is largest.

## What was built (branch `tpc-migration`, uncommitted, flag default off)
- `CassandraRelevantProperties.CQL_INLINE_READS` (`cassandra.tpc.cql_inline_reads`), read once at startup.
- `Dispatcher.dispatch`: if the request qualifies, run its `RequestProcessor` on the event loop via
  `ShardReads.runInline` instead of submitting it to the NTR pool.
- `CqlShardRouter.isInlineRead` → shared predicate `CqlShardRouter.resolve` (also used by ingress routing):
  prepared single-partition SELECT; single-column partition key bound to one marker; no key-range, IN, token,
  secondary-index or filtering restriction; not a virtual or local-system table; built-in query handler; partition
  denylist off for reads; keyspace RF=1; CL ONE/LOCAL_ONE. Never throws on the loop (falls back to NTR). Counter
  `CqlInlineReads`.
- `ShardReads.runInline` marks the thread; `ShardReads.runOnOwner` then runs the local read inline rather than via
  `Stage.READ` (where it could queue while the loop blocks waiting for it). Counter `ShardLocalReadOwnerInline`.
- Test: in-JVM dtest `CqlInlineReadTest` (native protocol): routable reads correct and inlined; RF=3, QUORUM and
  IN reads correct and not inlined. Passes; `CqlIngressReadRoutingTest` re-run green after the predicate refactor.

## Why it is not production-ready
The read path is synchronous. Inline execution is safe only while the read cannot block, because a blocked event
loop stalls every connection it serves. The experiment guaranteed that by construction (RF=1, CL ONE, data in the
memtable). In production a read can block on:
1. **Remote replicas** — RF>1 with CL>ONE, or the local node not a replica: the coordinator waits on the network.
2. **Disk** — sstable reads that miss the chunk cache / page cache (`ChannelProxy` reads are synchronous).
3. **Auth** — permission/role cache misses trigger internal reads.
4. **Partition denylist** misses — synchronous distributed read.
5. **Long work** — large partitions, many sstables, tombstone-heavy reads, paging through wide rows.
6. **GC** — unchanged, but a pause now stalls loops instead of pool threads (no worse for the request, but all
   connections on a loop share it).

## Design options
- **(A) Predicted-non-blocking fast path (incremental, SEDA-compatible).** Inline only when the read is known not
  to block — e.g. local replica + CL ONE/LOCAL_ONE + every sstable it must touch has the needed chunks cached (or
  memtable/row-cache only) — else the NTR path as today. Smallest change; needs a cheap, conservative
  "will not block" predicate and a guard (bounded inline budget per loop iteration, fallback when a loop is busy).
- **(B) Try-inline with bail-out.** Start inline; on the first operation that would block (cache miss, remote
  replica), suspend into a continuation on the pool. Needs restartable read execution — close to an async read path.
- **(C) Async read path.** Make reads non-blocking end to end (async disk I/O, async coordination). Largest change;
  also the foundation thread-per-core would need, and the place io_uring fits.

## Open validation (before proposing upstream)
- Coordinator reads at RF=3 / CL QUORUM (option A excludes them; quantify what share of real traffic qualifies).
- Disk-backed reads with realistic chunk-cache hit rates (how often does the predicate hold?).
- Mixed read/write workloads; many client connections; unconfined many-core nodes (pool oversizing matters).
- Fairness: one hot connection's inline reads delaying other connections on the same loop.
- Bare metal, to rule out VM-specific wake-up costs inflating the gain.
