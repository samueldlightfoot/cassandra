# TPC program — results ledger

One row per measured experiment, newest first. Verdicts are the pre-registered ones; detail in the linked folder.

| Date | Experiment | Rig | Verdict | Where |
|---|---|---|---|---|
| 2026-11-29 | R1 request-pool size control | 3×ccx23 RF=3 | *pending* | `i3-read-chain/` §8 |
| 2026-11-13 | R1 async coordinator reads vs sync | 3×ccx23 RF=3, 3 vCPU/node | QUORUM pass: CPU/read −4…−9%, p99 −55…−70% below knee; capacity ≥ +50% (unproven vs pool size). LOCAL_ONE CPU-neutral, one p99 miss (+0.27 ms) | `i3-read-chain/` §7 |
| 2026-11-11 | Inline reads at RF=3 | 3×ccx23 RF=3 LOCAL_ONE | Lever generalises (memtable + flushed); proceed to R1 | `inline-reads-rf3/` |
| 2026-11-09 | Write routing vs config-only control | ccx53, 6 vCPU, RF=1 | 24 memtable shards matches routing (capacity, p99) → write win is a mis-sized default, not TPC | `write-routing-hardening/` A1 |
| 2026-11-09 | Writes under load (`p8`) | ccx53, 6 vCPU, RF=1 | Routing beats off: p99 −70…−98% at ≥80% knee, capacity +11–12%, contended puts → 0 | `cloud-locality-gate/` §Phase 7 |
| 2026-11-08 | Hop elimination: inline reads on event loop (`p6b`, `p7`) | ccx53, 6 vCPU, RF=1 | CPU/read −16–29%, p99 −36–49%, throughput +3–4%; p999 unchanged (GC) | `seda-inline-reads/`, `cloud-locality-gate/` |
| 2026-11-08 | Read data ownership / locality gate | ccx53, multi-L3 | STOP: placing a read on its data's chiplet gains nothing; handoffs dominate | `cloud-locality-gate/` §VERDICT |
| 2026-07-15 | Tier 0/1: alloc gap, loaded tail (small box) | bare metal 6c | Gap is non-future allocation; write-only can't be CPU-bound on owned HW → pivot to reads | `planning/phase-4-poc/increments/tpc-alloc-gap`, `tpc-tier1-loaded-tail` |
| 2026-07-14 | TPC CPU parity | bare metal 6c | Two small fixes closed 76% of +6pp gap → parity with trunk | `planning/phase-4-poc/increments/tpc-cpu-parity` |

## Cross-cutting conclusions so far
- The removable cost is thread handoffs, not data placement (reads and writes, single node).
- What has paid: run-to-completion on the event loop (reads) and the async coordinator (QUORUM). Data ownership
  has not paid on either path once a config control is applied.
