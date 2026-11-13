# Progress — Inline read fast path

## 2026-11-08 — Split out of the cloud locality gate
- Origin: `tasks/tpc-cloud-locality-gate/` Phases 5–6. Thread-per-core's data-ownership arms gained nothing;
  the hop-elimination arm (`cassandra.tpc.cql_inline_reads`) won clearly under load (run `p6b`). Recorded here as
  a standalone SEDA optimisation so it can proceed independently of the TPC program.
- Code exists on branch `tpc-migration` (uncommitted, flag default off) — see findings §What was built.
- Rig, harness and teardown: `tasks/tpc-cloud-locality-gate/rig/` (provision.sh, deploy.sh, arm.sh `inline`,
  sweep.sh with JVM-CPU and parquet latency, teardown.sh). Runbook: `~/repos/agent-common/rig/cloud.md`.
- Next: Phase 1 (eligibility) — no rig needed.
