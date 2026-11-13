# Continuation prompt (paste into a fresh session)

> Resume the Cassandra thread-per-core (TPC) program on branch `tpc-migration` in `~/repos/fork/cassandra`.
> The program was re-targeted on 2026-11-08: read **`tasks/tpc-migration-planning/phase-3-execution-model/design-target.md` §11
> (DECISION D8)** and **`increments.md` "Re-targeted order (2026-11-08)"** first. Then read
> `tasks/tpc-cloud-locality-gate/{task_plan.md, findings.md, progress.md}` (the evidence) and
> `tasks/seda-inline-read-fastpath/findings.md` (the one clear win). Lessons: `tasks/lessons.md` (entries dated
> 2026-11-08). Rig runbook: `~/repos/agent-common/rig/cloud.md` + `gotchas.md`.
>
> **Results already in (2026-11-08):** read data ownership is closed (light load and under load, `p7`); hop
> elimination (run-to-completion on the event loop) wins and replicated on two boxes (`p6b`, `p7`) — findings.md.
>
> **Two tasks, in this order:**
>
> **1. Close the write-path question (cloud-gate Phase 7, harness ready, ~1 h, pre-registered in task_plan.md Phase 7).**
> Hetzner rig via `tasks/tpc-cloud-locality-gate/rig/`: `provision.sh` → `deploy.sh` → on the node run
> `./c2c > c2c.txt && python3 -I blocks.py c2c.txt` TWICE (groups must be identical and disjoint; layout changes
> per instance) → pick 6 vCPUs inside one L3 group → `echo <cpus> > /root/cpuset; /root/irq.sh <a different group>`.
> First a write knee probe: `MODE=write CONNS=8 CAP=400000:2 bash sweep.sh <label> 500000 "100000 200000 300000"` on
> arm `off`, using `jvm_cpu: us_per_read` (exact CPU) and p99 to place 50/80/95% points. Then the A/B from a FROZEN
> copy of rig/ (copy to a new scratchpad dir, rewrite HERE/OUT paths — see progress.md for the pattern):
> `RUN=p8 MODE=write CONNS=8 CAP=400000:2 bash ab.sh 500000 '<rates>' '<one CPU per group, e.g. 22;23;24;25;26;27>' 'off wroute wpin wpin wroute off'`
> then `DURABLE=false` (no commitlog) with arms `off wroute wroute off` as the commitlog-isolation control.
> Chain `rig/teardown.sh` after every run and confirm `TEARDOWN VERIFIED`. Record results in findings.md under a
> new §Phase 7 with the pre-registered verdict; note memtable Contended/Uncontended puts (mechanism) and the
> per-shard completed counts (skew check).
>
> **2. Start the main track R1 — I3 read chain (async coordinator for reads).** Spec: `design-async-coordinator.md`
> (read chain, steps 0–3) and increments.md §6 + "Re-targeted order" row R1. Write committed-quality code behind
> `cassandra.tpc.async_coordinator`; RF=3 in-JVM dtests at ONE/QUORUM/ALL; gate per the R1 row. New task folder
> `tasks/i3-read-chain/` (task_plan/findings/progress). Plan first, check in with the user before coding.
>
> **Hard rules from this program (do not relearn):**
> - CPU = Cassandra JVM utime+stime from `/proc/<pid>/stat` (sweep's `jvm_cpu`). In-guest PMU counters and
>   pidstat/mpstat windows were wrong here. Decide on CPU µs/op, throughput and p99 only.
> - Confine Cassandra (`/root/cpuset`) so one ccx43 loadgen (~300k ops/s single process) can saturate it; use
>   8 client connections (32 inflated client latency outside Cassandra); `--no-ramp` stress jar (branch
>   `no-ramp-flag` in `~/repos/cassandra-easy-stress`, uncommitted).
> - Every arm logs the counters of the path it claims (routing_after, CqlInlineReads, shard_completed); a run that
>   doesn't move them is invalid.
> - Run long jobs from a frozen script copy; never edit a running script; teardown must positively verify.
> - Commit messages: no phase/increment labels, no Claude signature.
>
> **State at hand-off:** nothing running on Hetzner (verify `hcloud server list` is empty with
> `HCLOUD_TOKEN=$(cat ~/repos/agent-common/.secrets/hcloud.token)`). Uncommitted on `tpc-migration`: shard pinning
> (`shard_cpu_groups`, positional), whole-read ingress routing (`cql_ingress_read_routing`), inline reads
> (`cql_inline_reads`), dtests `CqlIngressReadRoutingTest` / `CqlInlineReadTest`, `ShardExecutorsTest` additions,
> tasks/ docs. All flags default off. Ask the user before committing.
