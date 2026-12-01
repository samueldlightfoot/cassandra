# TPC program — independent state assessment (2026-11-29)

Independent review (Fable 5.2 subagent, read-only), saved verbatim apart from formatting. Code: `tpc-migration` @
`03440cb841` vs `trunk` (merge-base `50ddce8455`). Paths relative to `tasks/cassandra/tpc/`; code under
`src/java/org/apache/cassandra/`. **[V]** = checked in code/raw data; **[I]** = inferred. Spot-checked by the main
session: §1.1 (always-async write path) and §2.4 item 2 (`pq_stats.py` bins by scheduled start) both confirmed.

## Verdict
What is built is not thread-per-core: it is two SEDA-handoff removals on reads (inline on the event loop,
non-parking coordinator) plus an always-on (not flag-gated) async write coordinator. Every structural TPC piece is
no-gain, matched by config, or dead code. The handoff wins are real in direction and replicated, but their magnitude
is rig-bound. We are not seeing DSE-class gains, and these rigs cannot show them. Nothing measured confirms or
refutes DSE's claim.

## 1. Inventory: what exists in the code

### 1.1 The write path is always on, not flag-gated [V]
- `transport/Dispatcher.java:557`, `:728-732`: every request goes through `processRequestAsync`.
- `cql3/statements/ModificationStatement.java:705-745` → `StorageProxy.mutateWithTriggersAsync`
  (`service/StorageProxy.java:1352`): non-LWT writes never park a request thread.
- Also unconditional: fast paths in `AbstractWriteResponseHandler`, `AsyncFuture`, `ListenerList`, and the
  `Keyspace` / `SchemaConstants` caches.
- So every "off" arm since July is branch flag-off, not trunk. The last trunk comparison is write-only, RF=1,
  6-core bare metal (`planning/phase-4-poc/increments/tpc-cpu-parity/sidebyside-result.md`): instructions/op
  −0.28%, allocation +10%, tail noise. No read workload has ever been compared with trunk
  (`i3-read-chain/task_plan.md` decision 5 chose not to).

### 1.2 Flag-gated mechanisms, live when enabled [V]
| Flag | Code | Status |
|---|---|---|
| `tpc.cql_inline_reads` | `Dispatcher.java:155`; `transport/CqlShardRouter.java` (`resolve`, `isInlineRead`); `service/reads/ShardReads.java`; `AbstractReadExecutor.java:177`, `:230` | Paid. Synchronous read on the loop, so unsafe by design |
| `tpc.async_coordinator_reads` | `SelectStatement.java:384`; `StorageProxy.java:2628-2850` (`readAsync`, `ResumeOnce`) | Paid at QUORUM on 3-vCPU nodes; capacity unproven |
| `mutation.shard_routing`, `tpc.cql_ingress_routing` | `concurrent/ShardExecutors.java`; `db/MutationShardRouting.java`; `StorageProxy.java:2469-2486`; `db/MutationVerbHandler.java`; `Dispatcher.java:165` | Contention → 0, but matched by 24 memtable shards |
| `tpc.inbound_shard_dispatch` | `net/ShardInboundRouter.java`; `net/InboundMessageHandler.java:434` | dtest only; never perf-measured |
| `tpc.shard_cpu_groups` | `ShardExecutors.java:76`, `pin()` | Works; bought nothing for reads |
| `tpc.cql_read_routing` | `ShardReads.submitLocalRead` | Dead end: regression from two extra handoffs |
| `tpc.cql_ingress_read_routing` | `CqlShardRouter.resolve` (RF=1 only) | Dead end per the locality gate |

### 1.3 Dead code [V]
`io/uring/*`: ~3,050 lines incl. tests and JMH; nothing outside the package references it.

### 1.4 What the shard runtime actually is [V]
- `ShardExecutors` = N `sequential("Shard-i")` executors (`:60`, `:101`) added on top of every existing pool.
- No per-core event loop, connection ownership, per-shard I/O or shard-aware client.
- The memtable shard lock is still taken on the routed path (`db/memtable/TrieMemtable.java:559-568`).
- Commitlog, `writeOrder`, allocators, chunk cache and metrics stay global.
- "Data ownership" as tested = thread affinity for one memtable shard's lock, nothing more.

### 1.5 Not built [V]
R2 (no suspension anywhere; `ChannelProxy` reads synchronous); any async disk I/O; ops limiter and park guard;
async read repair; inline-materialization arm; per-shard commitlog / `writeOrder` / allocator; custom shard loop.

## 2. Evidence quality

### 2.0 "CPU per read" is busy time ÷ offered rate on always-busy nodes
- Metric = JVM utime+stime ÷ client rate (`i3-read-chain/rig/sweep3.sh`, `win.sh`). [V]
- RF=3 QUORUM: cluster at 8.26–8.75 of 9 cores at every step 50k–120k, both arms
  (`i3-read-chain/results/orch-run/q.log`). [V]
- RF=3 LOCAL_ONE flushed: off at 8.72 of 9 cores at 125k, half its capacity
  (`inline-reads-rf3/results/orch-run/c2-off-r1/summary.txt`). [V]
- Single node `p6b`: 125k × 38.3 µs = 4.8 of 6 cores at "37% of capacity" (`cloud-locality-gate/findings.md` §p6b). [V]
- `SEPWorker` sleep-spins idle workers in 10 µs × spinners intervals (`concurrent/SEPWorker.java:300-304`). [V]
- With 128 request + 32 read threads on 3–6 vCPUs, that spin plausibly explains most load-independent CPU, and
  "switches per read" (≈ constant per second: 6.5 × 50k ≈ 325k/s; 1.9 × 120k ≈ 230k/s). [I]
- So "CPU/read −16–29%" and "−4…−9%" are reductions in spin/wake overhead on tiny oversubscribed nodes, not in the
  cost of a read. Capacity agrees: RF=1 saturated throughput moved only +3–4%.
- "Wake-ups are the unit of cost" has not been separated from SEP spin policy; a config change might recover it,
  as with writes.

### 2.1 "Read data ownership gains nothing": supported narrowly, over-generalised
- Supported: hop-matched `whole` vs `off`, 2 rounds, 3 dataset sizes (`cloud-locality-gate/findings.md` §ab4, §ctl). [V]
- It tested L3 placement of a memtable point read (few cache lines, no lock) — nothing for ownership to remove. [I]
- No shared mutable state was partitioned (§1.4): the shared-nothing claim was not tested. [V]
- `ab4`/`ctl` ran at 5–7 of 32 vCPUs busy; the notes later declare in-guest PMU counts untrustworthy. [V]
- `p7` put 6 shard threads, netty loops and all SEDA pools on 6 vCPUs: its collapse is oversubscription. [V]
- DSE did not own reads either ("any available thread can be used to handle read requests", launch blog).
- Fair statement: thread-affine executors bolted onto SEDA do not help memtable point reads at ≤ 6 busy cores.

### 2.2 Inline reads: best-controlled result; magnitude is rig-bound
- Supported [V]: p99 −36–49% at RF=1, −55% near the knee at RF=3; capacity +3–7% RF=1, ~+25% RF=3 flushed; two
  boxes, two rounds, counters prove 100% inline, IRQs fenced, loadgen headroom shown.
- Confounds:
  - **No pool-size control.** At LOCAL_ONE a request thread never waits on the network, so `off` with
    `native_transport_max_threads` ≈ cores is the config-only analogue of the 24-shard write control. Never run. [V]
  - **Thread-to-core ratio** 21–43:1 (128 on 3/6 vCPU) vs 4:1 on a 32-core node; direction at scale unknown. [I]
  - **Dataset** 95 MB; the "flushed" cell is one sstable inside the 512 MB chunk cache
    (`config/DatabaseDescriptor.java:733-734`). Per-read work at its floor maximises a fixed handoff saving. [V]
  - **Workload** read-only: no writes, flush or compaction. [V]
  - **Connections** 24–72 pipelined; loop fairness untested. [V]
  - **Eligibility**: with 3 nodes RF=3 every read is eligible; the predicate excludes composite partition keys
    (`CqlShardRouter.computeReadPlan`) and, via an untraced bug, `WHERE k=? AND c=?` (`i3-read-chain/findings.md` §6). [V]
  - **Open anomaly**: off p99 ≈ 120 ms at 125k in the flushed cell, both rounds, unexplained. [V]

### 2.3 Write routing matched by config: solid at 6 vCPU, RF=1
- Pre-registered rule fired (`write-routing-hardening/findings.md`); raising the default shard count is a genuine
  upstream finding. [V] Untested above 6 cores and at RF=3.
- Not followed up: c2c HITM −27% under routing (`tpc-cpu-parity/sidebyside-result.md`) — the datum that should grow
  with cores. [V]

### 2.4 R1 at QUORUM: real direction, errors in the write-up
1. **No "below the knee" regime**: sync is at 8.26 of 9 cores at the lowest step; the 70k "knee" is a p99
   threshold inside an already-busy system. [V]
2. **"CPU/read converges at saturation" is an artefact.** `rig/pq_stats.py` bins by request start time, so `rate`
   ≈ offered even when an arm falls behind. [V] Sync at 120k ends with max latency 9.1 s after 45 s ⇒ ~1.09M
   backlog ⇒ ~96k/s completed; 105k gives the same (max 2.8–3.9 s → 96–98k/s). [I] Per completed read: sync ≈
   89 µs; async 72.9 µs at 120k and not yet saturated. [I]
3. **"≥ +50%"** compares async's top tested rate with sync's p99-defined knee. By throughput it is ≥ +24%
   (96–98k vs a clean 120k); upper bound unmeasured, async already at 8.75 of 9 cores. [I]
4. **Little's law is per node, not per cluster**: 128 ÷ 1.5 ms = 85k/s per coordinator ⇒ 256k/s across three. [V]
   The pool binds only if hold time reaches ~4 ms; sync does reach that at 70–90k (client p50 4.0–8.0 ms vs async
   1.5–2.1 ms), but at 70k only ~95 of 128 threads per node are held, so something other than pool exhaustion
   already separates the arms. [I]
5. Two rounds, one session, one rig.

**The pending pool control, read both ways**
- *512/1024 close the gap*: withdraw the capacity claim. R1 remains an enabling refactor for R3, not a performance
  result.
- *They don't*: the gain is R1's on this rig, but 512–1024 threads on 3 vCPUs can make sync worse for scheduler
  reasons; replicate at ≥ 16 cores.
- Either way: correct §7 of `i3-read-chain/findings.md` and report completed rate, not offered.

## 3. What DataStax published (web research)

**The 2x claim**
- Launch blog, 19 Apr 2018: "double the read/write performance of open source Apache Cassandra"; "a 2x throughput
  improvement" (https://www.datastax.com/blog/dse-advanced-performance-apache-cassandratm-goes-turbo, via Wayback).
  Conditions are chart captions only: cassandra-stress, 5 nodes, RF=3, CL QUORUM or ONE, "500GB density". Not
  published: hardware, cores, RAM, mix, row size, percentiles, baseline version (one caption: "DSE 5.1 left, DSE 6 right").
- 2x was an internal goal (Schumacher, Jun 2018,
  https://www.datastax.com/blog/zdata-confirms-dse-6-outperforms-open-source-cassandra).
- zData via InfoWorld (secondary; original offline): 5 × i3.8xlarge (32 vCPU, 244 GiB), ~2.5 TB total, 90/10
  write/read; ~3x over Cassandra 3.0, ~2x over DSE 5.1
  (https://www.infoworld.com/article/2256357/datastax-review-cassandra-made-faster-and-easier.html).
- Intel post, 2019: 40-core nodes, DSE 6.7 at 5x Cassandra 3.11; no workload detail
  (https://www.datastax.com/blog/new-intelr-hardware-pushes-dse-even-further-ahead-apache-cassandratm).
- No independent reproduction found.

**Mechanism**
- Token range divided among core threads for writes; reads on any thread (launch blog).
- "Netty and RxJava, plus custom code", libaio, and "improved performance on machines with more cores… with SEDA
  the more cores you added, the more contention" (Luciani — a DataStax video interview, not a conference talk:
  https://www.datastax.com/resources/video/thread-core-jake-luciani).
- Chunk cache "central component… fully replaces the OS page cache for database read operations" confirmed
  (https://docs.datastax.com/en/dse/6.9/managing/configure/chunk-cache.html); default ≈ ¼ of non-heap RAM; AIO via
  libaio on SSDs; DSE 6.0/6.7 advised disabling AIO for Search/Analytics.

**Lineage**
- CASSANDRA-10989 (Yeschenko, 2016, still open) credits Benedict's NGCC suggestion.
- Only public numbers: Tyler Hobbs on CASSANDRA-10993 — memtable-only reads, one c4.3xlarge, ~+15% throughput for
  both RxJava and FSM prototypes, worse p99 (160 vs 111 ms). Paraphrased by the fetch tool; treat as accurate, not
  verbatim (https://www.mail-archive.com/commits@cassandra.apache.org/msg165187.html).

**Afterwards**
- DataStax's successor product reverted: HCD "uses a staged event-driven architecture (SEDA)… primarily uses the OS
  page cache" (https://docs.datastax.com/en/hyper-converged-database/1.2/manage/configure/chunk-cache.html). No
  rationale published; no DSE-TPC vs Cassandra 4/5 numbers exist publicly.

**Enberg et al., ANCS'19** (https://penberg.org/papers/tpc-ancs19.pdf): 2 × 12-core (48 threads), in-memory, p99
only; the 71% is update tail with IRQ affinity configured; default config read p99 "up to 16% lower"; worse at few
connections; throughput not evaluated.

**User's DSE summary**: accurate on mechanism, chunk cache and lineage. Corrections: the "talk" is an interview;
the 2x baseline is DSE 5.1 / Cassandra 3.x with conditions largely unpublished.

## 4. Expected versus observed
| Where TPC is claimed to pay | Evidence | Our tests |
|---|---|---|
| Many cores (SEDA contention grows with cores) | DSE 32–40 cores; Enberg 24 | 3 and 6 vCPU — cannot show it |
| Data > memory, async I/O, userspace cache | DSE ~500 GB/node vs 244 GiB RAM; libaio; chunk cache | 95–380 MB, fully cached, no async I/O — zero evidence either way |
| Write-heavy mixed load with compaction | zData 90/10 | Read-only or write-only; no compaction/flush interplay |
| Old baseline | Cassandra 3.0/3.11 | Trunk has trie memtables and the 4.0 messaging rewrite; 2x vs 3.x ≠ 2x vs trunk [I] |
| Run-to-completion, fewer wake-ups | Enberg item 1 | Seen on the narrow LOCAL_ONE path |
| Memtable-only reads | 10993: ~+15% throughput, worse tails | Ours: +3–7% capacity, better tails — same order |

- Seeing: the handoff effect; the contention mechanism (counter → 0, HITM −27%).
- Not seeing: anything near 2x — expected given the rows above. The only public memtable-read number (+15%) says
  the memtable path was never where 2x came from.
- RxJava vs Netty futures: irrelevant to the gains (10993 Rx and FSM tied). Relevant to R2's cost: a chunk-cache
  miss happens deep inside synchronous pull iterators that futures cannot suspend; options are retry-from-start on
  miss (`NotInCacheException` shape), continuation-passing rewrite, or virtual threads. [I]
- Cautionary signals: DataStax reverted to SEDA in HCD; 10993 worsened tails; this program's own io_uring result
  (one thread at QD32 = 62% of 50-thread psync, `planning/phase-2-benchmark/verdict.md`).

## 5. Gaps and next steps
- **R2 (suspendable local read): premise weak as ordered.** With a small I/O pool a miss costs a hop, as today; R2
  has no gain of its own, it only makes R3 safe. In a disk-bound regime a 1–10 µs handoff saving is negligible
  against a 100 µs miss; the lever there is I/O concurrency and CPU per I/O (untested). Most invasive,
  hard-to-reverse change in the plan. Don't build until inline pays on sstable-backed data at ≥ 16 cores.
- **R3 (generalised run-to-completion): right direction**; value depends on the same unproven scaling; needs the
  eligibility gaps closed (composite keys, clustering restrictions).
- **R4: keep conditional, re-scope** to write ownership at ≥ 32 cores vs a tuned-shards control (what DSE did,
  where HITM −27% points). Read ownership stays dropped.
- **Order change**: reverse "big box last" for existing flags — it costs rig hours, not code.

**Cheapest experiment set (one session, no code)**
1. **Pool control for inline**: `off` with `native_transport_max_threads` ∈ {cores, 2 × cores} vs inline, under
   `p6b` conditions. *The single cheapest run that could overturn the headline result.*
2. **Core scaling**: inline/async vs off vs **trunk** at 6, 16 and 28 vCPU confinement (ccx63), multiple loadgens.
3. **Data realism**: dataset > chunk cache but page-cache resident; 90/10 and 50/50 mixes with compaction; inline on.
4. **Disk-bound on trunk**: dataset > RAM (cgroup cap); sweep `concurrent_reads` 32–256. If throughput tracks
   threads to the device limit with CPU to spare, async I/O buys only CPU per I/O — that sizes R2's prize.

Report completed rate and an idle-corrected CPU measure in every cell.
