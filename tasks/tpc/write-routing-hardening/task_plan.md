# Plan — Harden the write-routing result

**Goal.** Before any write-up or upstream step, test the four objections a reviewer will raise against cloud-gate
`p8` (findings §Phase 7): (1) config alone fixes it, (2) RF=1 only, (3) 6 cores only, (4) memtable-only, no flushes.
Each test has its decision rule fixed here, before the run.

**Baseline being challenged (`p8`).** 6 vCPU confined, RF=1 overwrite K=500k, offheap_objects, 2 stress procs:
off plateaus ~200k (memtable shard lock); wpin capacity +11–12%, p99 −70…−98% at 150k/175k; contended puts → 0.

**Fixed harness (unchanged from p8 unless stated).** Same jar (8 Nov 20:33), same rig scripts (frozen copy per run),
JVM CPU from /proc, 2 rounds, interleaved order, verified teardown chained. Quota 48 dedicated vCPU → sessions A and B
run sequentially, not together. Arm smoke test (counters move) before every A/B.

## Session A — single node (ccx53 + ccx43, ~€1.6/h, ~2.5 h)

### A1. Config-only control (most important)
- [ ] Arms: `off` · `shards4x` (off + `-Dcassandra.memtable.shard.count=24`) · `cw6` (off + `concurrent_writes: 6`) · `wpin`.
      Order off,shards4x,cw6,wpin,wpin,cw6,shards4x,off. Rates 150k/175k + 260k capacity step (90k dropped: no contention).
- [ ] Log contended-put share per step for every arm (config arms should also cut it, by a different route).
- **Decision:** a config arm within 5% of wpin's capacity AND within 2× of wpin's p99 at 150k and 175k, both rounds →
  **config explains the result**; recommend the default change upstream; routing's case shrinks to whatever residual remains.
  Otherwise → routing removes something config can't; the p8 claim stands.

### A2. Core scaling
- [ ] Cassandra on 12 vCPU (two 6-vCPU blocks if the measured L3 groups allow one group of ≥12; else 12 within one group).
      Knee probe off first (PROCS=3–4; confirm loadgen headroom with per-core mpstat), then off vs wpin, 2 rounds, ~50/80/95% + capacity.
- **Decision:** wpin's capacity gain at 12 vCPU ≥ its gain at 6 (≥ +11%) → the lock ceiling grows with cores (stronger
  claim). Smaller but positive → benefit holds, doesn't grow. ≤0 → the 6-core result doesn't generalise; say so.

### A3. Flushing / disk-backed
- [ ] K=5M, default memtable space (flushes + compaction during the run). Arms off vs wpin, 2 rounds, rates from a short knee probe.
- **Decision:** wpin beats off on p99 at ≥80% of knee AND capacity, both rounds → holds with flush/compaction.
  Otherwise → the win is memtable-only; scope the claim accordingly.

## Session B — RF=3, three nodes (3 × ccx33 8 vCPU + ccx43 loadgen = 40 vCPU, ~2 h)

### B1. RF=3 writes
- [ ] Harness: provision 3 Cassandra nodes (one seed), each confined to 6 vCPU in one measured L3 group, NIC IRQs off
      Cassandra's CPUs; stress over all three hosts; RF=3 keyspace.
- [ ] Arms: `off` · `wpin` (shard_routing + cql_ingress_routing + pinning) · `wpin+inbound` (+ `inbound_shard_dispatch`, replica
      MUTATION_REQ routed at messaging ingress). CL ONE and QUORUM (driver default is the stress tool's; set explicitly).
- [ ] Mechanism per node: contended puts (must → 0 on every node, including replica-only applies), misrouted 0, shard skew.
- **Decision:** a routed arm beats off on p99 at ≥80% of the cluster knee AND capacity, both rounds, at QUORUM →
  write routing holds at RF=3. If only `wpin+inbound` wins → replica-ingress routing is part of the minimum shippable unit.

## Out of scope
Finishing the p8 no-commitlog control (one round already shows the direction; low decision value). Reads.

## Review (A1, 2026-11-09)
A1 MET → config (24 memtable shards) matches routing+pinning; see findings. A2/A3/B1 not run — user to decide (plan was "A1 first, then decide").
(filled after the runs)
