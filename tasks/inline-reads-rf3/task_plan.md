# Plan — Does the inline-read win survive a real RF=3 cluster?

**Why.** The only TPC-family lever still standing is run-to-completion on the arrival thread (cloud-gate `p6b`/`p7`:
CPU/read −16…−29%, p99 −36…−49%, single node, RF=1, CL ONE, memtable). Data ownership is closed on reads and writes
(cloud gate; write-routing-hardening §A1). This test decides whether R1–R3 (async coordinator → suspendable read →
general run-to-completion) is worth months, or whether to close the program and ship the small wins.

**Key design fact (code, 2026-11-09).** `CqlShardRouter.resolve` admits inline reads only at RF=1 (`:247`) because
the read path is synchronous: an event loop that contacts a remote replica blocks on the network. At RF=3 CL ONE with
a token-aware client the coordinator is always a replica, but replica choice goes through the snitch — the dynamic
snitch can rank a remote replica first, precisely under load. So the extension must make "local-only" a guarantee,
not a likelihood.

## Phase 1 — Code (flag `cassandra.tpc.cql_inline_reads`, default off, unchanged flag-off)
- [x] Predicate: replace `RF == 1` with "this node is a full replica of the key" (non-throwing placement lookup on the
      loop; null/exception → not inline). CL ONE/LOCAL_ONE only; transient replicas excluded.
- [x] Replica plan for an inline read: local replica first, contact exactly one (bypass snitch reordering). Tripwire
      counter `CqlInlineReadRemoteContact` (must stay 0) where the executor sends to a non-local replica on an inline thread.
- [x] Speculation: CL ONE local read completes synchronously before any wait, so speculation never fires — verify, and
      exclude ALWAYS speculative_retry tables from inline (they send a second request up front).
- [x] In-JVM dtest, 3 nodes RF=3: CL ONE inline reads correct + counted; READ_REQ messages sent = 0 (message filter
      count); QUORUM/ALL and non-routable shapes not inlined; down local replica impossible by construction (coordinator
      is the local node) — test a table with ALWAYS speculation is not inlined. Run on macOS (in-JVM forms clusters).
      As built: tripwire is `CqlInlineReadNotLocal`; ALWAYS tables are inlined but pinned to a never-speculating local
      executor (dtest asserts 0 READ_REQ on an ALWAYS table).

## Phase 2 — Bench — DONE 2026-11-11: C1+C2 hold → proceed to R1 (Hetzner; 3 × ccx23 Cassandra + ccx53 loadgen = 44 vCPU)
Revised 2026-11-10: the first rig (3 × ccx33 + ccx43 loadgen) was client-bound — single-queue loadgen NIC (fixed with
RPS) and ~80% loadgen CPU at the cluster knee. Now Cassandra 3 vCPU/node (+1 for IRQs), 8 GB heap, and a 32-vCPU loadgen.
Rig: 3 nodes, each confined to 3 vCPU inside one measured L3 group, NIC IRQs
off Cassandra's CPUs, RF=3, token-aware client (driver default), 8 connections/process, JVM CPU from /proc on every node
(sum), latency from parquet. Arms `off` / `inline`, order off,inline,inline,off; knee probe per cell first.
| Cell | Data | CL | What it answers |
|---|---|---|---|
| C1 | memtable-resident (as p6b) | ONE | Does the p6b win survive RF=3 cluster conditions (gossip, other nodes' traffic, token-aware spread)? |
| C2 | flushed to sstables, page-cache + chunk-cache warm | ONE | Does it hold on the sstable read path (disk-backed but cache-hit — R3's common case before R2)? |
| C3 | memtable-resident | QUORUM | `off` only: CPU/read and thread wake-ups/read (context switches via /proc) — sizes the handoff share R1–R3 could remove at QUORUM. |
- **Decision (pre-registered):**
  - C1 AND C2: inline beats off on CPU/read AND p99 at ≥80% of knee, both rounds → the lever generalises; proceed
    with R1 (and use C3's handoff share to set R1–R3's expected payoff at QUORUM).
  - C1 holds, C2 doesn't → the win is memtable-only; R2/R3's value is doubtful → close the TPC program, ship small wins.
  - C1 fails → the single-node result doesn't survive a cluster → close the program; write up the negative results.

## Out of scope
Disk-miss reads (needs R2), QUORUM inline (needs R1), shard-aware/connection-owned clients.

## Cost
Phase 1: ~half a day + dtests. Phase 2: one session, ~2–3 h cloud (~€4–5).
