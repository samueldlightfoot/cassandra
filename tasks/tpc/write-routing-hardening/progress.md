# Progress — Harden the write-routing result

- 2026-11-09 — Plan written; awaiting user OK. Baseline: tpc/cloud-locality-gate findings §Phase 7 `p8`.
- User chose: A1 (config-only control) first, then decide. Harness: arm.sh `shards4x` (-Dcassandra.memtable.shard.count=24)
  and `cw6` (concurrent_writes 6); every arm resets both; sweep header logs them. Provision + deploy launched.
- 14:2x rig up (same IPs); both boxes rebooted at 14:22 after deploy (cloud-init kernel), files intact. L3 groups
  `0-9;10-25;26-31` (identical twice). cpuset 18-23, IRQs → 0-9. Smoke: shards4x → DefaultShardCount 24 (JMX);
  cw6 → MutationStage concurrency 6.
- A1 launched from frozen scratchpad/rig-a1/run.sh: RUN=a1 PROCS=2 rates 150k/175k/260k,
  order off,shards4x,cw6,wpin,wpin,cw6,shards4x,off; teardown chained.
- 15:27 A1 done (rc=0); TEARDOWN VERIFIED 15:28:09. Verdict: config explains it (findings §A1).
