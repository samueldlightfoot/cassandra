# Findings — I3 read chain (R1): code map vs spec

Mapped 2026-11-09 against `tpc-migration` (HEAD e3e5d29cba + uncommitted inline-read work). Spec:
`tpc/planning/phase-3-execution-model/design-async-coordinator.md`; gate: `increments.md` R1 row; why:
`design-target.md` §11 D8. Refs are `src/java/org/apache/cassandra/...` unless stated.

## 1. Half of I3 already landed, unflagged
Commits 3ccf35950e, cb036fbc9c, a37e9e8f6d, 5ddb809e89, d0eb25ad2d, 7db2bb3c09 — always on; no
`cassandra.tpc.async_coordinator` flag exists.

| Spec item | As built | Where |
|---|---|---|
| Message.Request.executeAsync | exists; default wraps sync execute; tracing stop on completion with captured locals | transport/Message.java:297-363 |
| Statement async | CQLStatement.executeAsync default = ImmediateFuture(execute) | cql3/CQLStatement.java:104-107 |
| QueryHandler async | processAsync/processPreparedAsync/processBatchAsync defaults; QueryProcessor.processStatementAsync | cql3/QueryHandler.java:62-90; QueryProcessor.java:330-349 |
| Message overrides | Query/Execute/Batch | QueryMessage.java:140; ExecuteMessage.java:217-283; BatchMessage.java:247 |
| Dispatcher async branch | UNCONDITIONAL; already-done fast path | transport/Dispatcher.java:551-642 (fast path :608-624), :720-753 |
| ContinuationContext | none; Dispatcher captures ExecutorLocals + CoordinatorWarnings.captureAndClear AFTER executeAsync returns, restores in finalizeResponse | Dispatcher.java:594-601, :650-683 |
| Deadline authority | per-handler timer on the channel event loop (RequestTime.timeoutScheduler) | Dispatcher.java:180-216, :373; AbstractWriteResponseHandler.java:175-220 (outcome()) |
| In-flight | inFlightAsyncRequests gauge (drain only); no ops limiter | Dispatcher.java:97-100, :796-801 |

Not built: park guard, ops limiter/WaitQueue (§4), FlushItem-per-request assert, QueryEvents listener offload (§1 A1 —
write completions call notifyExecuteSuccess on the completing thread, possibly REQUEST_RESPONSE: ExecuteMessage.java:285-287).
=> R1's "flag-off byte-identical" baseline is THIS branch flag-off, not trunk.

## 2. Current read path (single-partition SELECT)
1. Dispatcher.dispatch :123-174 → NTR submit :172, or event loop via ShardReads.runInline when cql_inline_reads (:149-154; RF=1/CL ONE).
2. RequestProcessor.run :370-375 → processRequest :720 → processRequestAsync :551 → executeAsync.
3. ExecuteMessage.executeAsync :217 → processPreparedAsync → processStatementAsync :330 (authorize/validate: sync AuthCache, M7) → SelectStatement.executeAsync = default sync wrap.
4. SelectStatement.execute cql3/statements/SelectStatement.java:369-449; branch :427 — unpaged/limit≤page → :515-529; else (driver default page 5000, any SELECT without LIMIT) → SinglePartitionPager → :604-651.
5. AbstractQueryPager.fetchPage service/pager/AbstractQueryPager.java:73-86 → SinglePartitionReadCommand.execute db/SinglePartitionReadCommand.java:541-547 → StorageProxy.read(Group.one). Pager state updates at close. Paged IN → MultiPartitionPager fetches lazily during iteration (MultiPartitionPager.java:218).
6. StorageProxy.read service/StorageProxy.java:2582-2601 (denylist sync check; SERIAL → readWithConsensus) → dispatchReadWithRetryOnDifferentSystem :2851-2947 (Accord split + retry loop) → readRegular :2961-3008 (read metrics, per-CL, per-table coordinatorReadLatency; timed around fetchRows only) → fetchRows :3057-3127.
7. fetchRows: getReadExecutor → executeAsync (sends) → maybeTryAdditionalReplicas → awaitResponses → maybeSendAdditionalDataRequests → awaitReadRepair → getResult → concatAndBlockOnRepair :3016-3041.
8. Sends: AbstractReadExecutor.makeRequests service/reads/AbstractReadExecutor.java:138-177; local leg: ShardReads.runOnOwner :172 (uncommitted) → shard submit → Stage.READ.maybeExecuteImmediately :175 (inline local read on caller when a permit is free).
9. Materialization: SelectStatement.processResults :659-671; ClientRequestSizeMetrics :444-445; ExecuteMessage.onExecuteSuccess :285-320; Dispatcher.finalizeSuccess :685-697; flush :734-752.
Delivery: net/ResponseVerbHandler.java:64/:80/:85 on REQUEST_RESPONSE (concurrent/Stage.java:52). Reaper net/RequestCallbacks.java:71, :149-157 → INTERNAL_RESPONSE; ReadCallback.invokeOnFailure=true :285.

## 3. Park inventory (re-verified)
| # | Park | Site | Thread | Spec |
|---|---|---|---|---|
| B1 | speculation wait — also NeverSpeculating (:305 waits before checking logFailedSpeculation) | AbstractReadExecutor.shouldSpeculateAndMaybeWait :250-274, park :273 → ReadCallback.awaitUntil :122-132 | NTR | R2 (Never-variant missed) |
| B2 | CL wait | awaitResponses :431-467 → ReadCallback.awaitResults :134-214, park :136; condition :71 signalled :242/:281 | NTR | R1 |
| B3 | repair-read speculation wait | AbstractReadRepair.maybeSendAdditionalReads repair/AbstractReadRepair.java:188-207, park :196 | NTR | MISSING |
| B4 | full-data repair read | AbstractReadRepair.awaitReads :159-177, park :167; resolve :176 (lazy) | NTR | R3 |
| B5 | repair-write speculation | BlockingPartitionRepair.maybeSendAdditionalWrites :216-218, from concatAndBlockOnRepair close :3029 | NTR (materialization) | MISSING |
| B6 | repair-write acks | BlockingReadRepair.awaitWrites :165-197 → BlockingPartitionRepair.awaitRepairsUntil :190-208 (latch :104); Accord repairFuture.get BlockingReadRepair.java:260 | NTR (materialization) | R4 |
| B7 | SRP round | ShortReadPartitionsProtection.java:201 (local leg mEI :190) — mismatch + >1 replica + limited | materialization | §1 (drift :191→:201) |
| B8 | RFP round | ReplicaFilteringProtection.java:186 — filtering/index only | materialization | §1 (drift :175→:186) |
| B9 | lazy page fetch | MultiPartitionPager.java:218 (paged IN) | materialization | MISSING |
| B10 | inline local read (mEI) | AbstractReadExecutor:175, AbstractReadRepair:102, SRP:190 | caller | §1 rule |
| B11 | sync prefix | QueryProcessor:336 (auth), StorageProxy:2584-2596 (denylist) | NTR | M7, lawful |

Structural facts:
- BlockingPartitionRepair extends AsyncFuture (:61-62) but is NEVER completed (no trySuccess; ack :127-131 only decrements the latch). Composing on it today hangs.
- Repair writes are sent DURING materialization: DataResolver.resolveWithReadRepair DataResolver.java:219-232 attaches a merge listener → repairPartition → sendInitialRepairs as the iterator is consumed. B5/B6 can only follow ResultSet construction.
- Digest-match path (DigestResolver.responsesMatch :105 → getData :77) is one replica's in-memory response: materializing it cannot reach B4–B9. Only mismatch can.
- Read speculation sends via MessagingService.sendWithCallback (AbstractReadExecutor:371) — no mEI self leg. The no-inline rule binds only AbstractReadRepair:102 on continuation paths.
- Silent local-leg drop confirmed: DroppableRunnable.run StorageProxy.java:3551-3560 returns without signalling → the chain needs its own deadline timer (spec §5 E1 holds).
- awaitResults writes thread-locals: CoordinatorWarnings.update :162, snapshot.maybeAbort :180 (throws ReadAbortException). Dispatcher captures that state only after executeAsync returns (:599) → async completion must hold its own reference.
- readRegular latency (:2995-3006) excludes close-time repair waits; the async form must time the same span.
- Inline reads (CqlInlineReadTest) complete synchronously by construction → R1's already-done fast path must keep them hop-free.

## 4. Spec-vs-code drift
1. Step 2 and write half of step 3 exist, unflagged (§1).
2. Deadline = per-handler event-loop timer (AWRH), not per-request task on scheduledFastTasks. Reuse for reads.
3. BlockingPartitionRepair AsyncFuture never completed; "R4 mostly free" is wrong.
4. Uninventoried parks: B3, B5, B9, NeverSpeculating B1.
5. fetchRows step maybeSendAdditionalDataRequests (:3105-3109) and the Accord split/retry wrapper (:2851-2947) absent from spec.
6. Paging: default driver path is SinglePartitionPager; paged IN (MultiPartitionPager) cannot be pre-composed — spec's "IN via allOf" holds only unpaged.
7. QueryEvents offload (A1) absent on write half; for reads free iff terminal step runs on requestExecutor.
8. Line drift: fetchRows 2649-2718→3057-3127; concatAndBlockOnRepair 2607-2620→3016-3041; DroppableRunnable 3142-3151→3541-3560; awaitResults call :428→:435; startRepair :451→:458; speculation :305,321+→:303-373; SRP :191→:201; RFP :175→:186. ReadCallback refs unchanged.
9. Hop accounting (hypothesis, unmeasured): today remote-ack read = 1 wake (RR → parked NTR). Spec's async = 1 wake (RR → requestExecutor) + promise + deadline timer + speculation timer. R1 alone likely CPU-neutral at best; payoff is R3.

## 5. Test inventory
In-JVM `coordinator().execute` runs prepared.execute synchronously (test/distributed/.../impl/CoordinatorHelper.java:70; paging Coordinator.java:164-200) — bypasses executeAsync and Dispatcher. Existing read dtests cover only the sync path.
Unit (test/unit/.../service/reads/): ReadExecutorTest, DigestResolverTest, DataResolverTest, AbstractReadResponseTest; repair/: BlockingReadRepairTest, ReadRepairTest, AbstractReadRepairTest, DiagEventsBlockingReadRepairTest, ReadOnlyReadRepairTest; utils/concurrent/AsyncPromiseTest.
In-JVM dtests: ReadRepairTest, ReadRepair{Point,Slice,Range,In,Collection,Unrestricted}QueriesTest, ReadRepairEmptyRangeTombstones*, ReadDigestConsistencyTest, ReadSpeculationTest (ByteBuddy :268), ReadFailureTest, ShortReadProtectionTest, PagingTest, SimpleReadWriteTest, TimeoutAbortTest, metrics/RequestTimeoutTest, metrics/CoordinatorReadLatencyMetricTest, thresholds/{TombstoneCountWarning,CoordinatorReadSizeWarning,LocalReadSizeWarning,ReplicaWarning}Test, CqlInlineReadTest, CqlIngressReadRoutingTest, ShardRoutedLocalReadTest, NonBlockingWriteDispatchTest (native-driver template).
Gaps (native driver, 3 nodes, RF=3, ONE/QUORUM/ALL): correctness (prepared+simple, unpaged/single-page/multi-page/LIMIT/unpaged IN); digest mismatch → blocking RR (+ SRP with limit+tombstones); speculation (ALWAYS, fixed ms + dropped replica; repair-read speculation B3); timeout (drop READ_REQ → ReadTimeout within deadline+slack, metrics, Dispatcher.isDone after); silent local-leg drop (ByteBuddy delay); failure (tombstone abort → READ_FAILURE; warnings delivered); repeated tracing; latency metrics move once per read; excluded shapes still correct flag-on.

## 6. Build notes (2026-11-13)
- **Async path coverage:** unpaged single-partition and unpaged IN (Group) reads, and single-partition paged reads
  (SinglePartitionPager via AbstractQueryPager.fetchPageAsync). Paged IN (MultiPartitionPager), aggregation,
  range/index, virtual tables, SERIAL, Accord tables: unchanged sync (default executeAsync wraps execute).
  Driver default fetch size 5000 → `SELECT … WHERE k IN (…)` without LIMIT is a *paged* IN and stays sync.
- **Inline-read predicate gap (not R1):** CqlShardRouter does not inline a point read that also restricts a
  clustering column (`WHERE k = ? AND c = ?`), only `WHERE k = ?`. Observed in AsyncCoordinatorReadTest; cause not
  yet traced (resolve returns null silently). Candidate broadening for the inline fast path.
- **Snitch may skip the local replica at QUORUM** in in-JVM clusters: a QUORUM read from node 1 can contact
  nodes 2+3 only, so "received" at timeout can be 0. Tests must not assume the local leg answered.

## 7. Gate run (2026-11-13) — unattended, 2 rounds per arm, order sync, async, async, sync
Rig per task_plan "Gate run". Fill 500,015 partitions/node. Teardown verified 12:09Z; orchestrator + key deleted.
Counters: Q async → AsyncReadsResumed ≈ every read (c1: 8.6M resumed, 2k immediate); L async → every read inline
and immediate (c1: 17.7M immediate, 0 resumed); CqlInlineReadNotLocal and CqlInlineReadsResumed 0 in all 111 samples.
Logs: results/orch-run/{master,q,l}.log. Values r1/r2.

### Q — QUORUM (primary)
| offered | CPU µs/read sync → async | p99 ms sync → async | p999 ms sync → async | switches/read sync → async |
|---|---|---|---|---|
| 50k | 165.2/165.4 → 150.7/155.7 (−9/−6%) | 7.80/10.24 → 3.53/3.11 | 30/26 → 44/12 | 6.5 → 4.4 |
| 70k | 122.5/121.6 → 114.8/117.3 (−6/−4%) | 9.82/10.41 → 3.56/3.29 | 15/15 → 10/7 | 4.7 → 2.8 |
| 90k | 93.9/93.0 → 94.2/95.0 (0/+2%) | 82/201 → 5.95/5.29 | 112/242 → 14/10 | 2.9 → 2.0 |
| 105k | 81.2/80.8 → 82.1/79.6 | 2,690/3,833 → 7.47/13.76 | | 2.2 → 1.6 |
| 120k | 71.5/71.1 → 72.9/72.8 | 8,956/9,193 → 13.6/18.6 | | 1.9 → 1.3 |

- Knee (sync: highest rate with p99 < 4× its 50k p99, both rounds) = 70k. Gate steps nearest 50/80/95% of 70k
  (35/56/66.5k) = 50k and 70k. **Both pass in both rounds:** CPU/read −4…−9%, p99 −55…−70%.
- Beyond the gate: sync collapses from 90k (p99 82–201 ms, then seconds); async holds p99 ≤ 19 ms through 120k,
  the top rate tried. Async's knee was not reached: QUORUM capacity at the sync knee's latency rises ≥ 50%.
- CPU/read converges at saturation (~8.5–8.8 of 9 cores in both arms), so the capacity gain is not CPU.
  Likely mechanism (not yet proven): the sync coordinator parks one Native-Transport-Requests thread per in-flight
  read; with the default pool (128) and ~1.5 ms QUORUM round trips, Little's law caps it near 85k/s — matching the
  observed knee. **Config control required before claiming this** (lesson from the write test): rerun `sync` with
  native_transport_max_threads raised (e.g. 512/1024) to see how much of the gap a pool size closes.

### L — LOCAL_ONE (non-regression; inline reads finish immediately in both arms)
| offered | CPU µs/read sync → async | p99 ms sync → async |
|---|---|---|
| 125k | 49.8/49.5 → 49.7/48.8 | 1.82/1.79 → 1.86/2.06 |
| 200k | 38.0/37.4 → 37.6/37.4 | 3.30/3.54 → 3.15/3.39 |
| 240k | 33.3/33.4 → 33.5/33.1 | 4.06/4.05 → 3.77/3.69 |
| 300k | 29.0/29.4 → 28.9/29.0 | 4.75/4.59 → 4.46/4.60 |

- CPU/read within ±1% everywhere. p99 within bounds at 7 of 8 points; **125k round 2 is +15% (1.79 → 2.06 ms,
  +0.27 ms)**, which misses the letter of the +10% bound. That round's worst-second p99 was 5.2 ms (a blip);
  round 1 at the same rate was +2%. Read as noise, but recorded as a miss, not waved through.

### Verdict (per pre-registered rule)
Q passes at every gate step in both rounds. L passes on CPU everywhere and on p99 at 7/8 points; one low-load
p99 miss of 0.27 ms. **R1 passes on its primary cell; the non-regression cell has one marginal p99 miss.**
Unexpected: R1 is not CPU-neutral at QUORUM below the knee (−4…−9% CPU/read, ~2 fewer thread switches/read), and
it lifts QUORUM capacity ≥ 50% at a p99 under 20 ms. The capacity claim needs the NTR-pool-size control first.

## 8. Request-pool size control (2026-11-29) — pool size is not the cap; larger pools make sync worse
Pre-registered in task_plan "Config control". Same jar (md5 6af5fcf8, kept at `results/ntr-run/apache-cassandra-6af5fcf8.jar`),
same rig shape (3 × ccx23, Cassandra on 3 vCPU each, ccx53 loadgen, 3 procs × 8 conns), new instances.
Order sync, sync1024, async, sync512, sync512, async, sync1024, sync; then L 125k sync, async, async, sync.
Every restart proved NTR MaxPoolSize = 128 / 512 / 1024 on all three nodes. Teardown verified 12:08:36Z.
**Completed rate** = completed requests ÷ 42 s measured window (the summary's `rate` column bins by scheduled
start and reads ≈ offered under backlog — §7 used it; see the correction below). Raw: `results/ntr-run/`.

### Q — QUORUM (values r1 / r2)
| offered | completed k/s sync · 512 · 1024 · async | p99 ms sync | p99 512 | p99 1024 | p99 async | CPU µs per completed read sync → async |
|---|---|---|---|---|---|---|
| 50k | 49.5 all | 8.55 / 3.73 | 9.42 / 4.74 | 8.35 / 3.95 | 3.88 / 1.82 | 155 / 151 → 132 / 123 (−15/−19%) |
| 70k | 70.1–70.2 all | 7.11 / 5.22 | 15.6 / 4.89 | 59.1 / 12.3 | 3.12 / 2.36 | 119 / 119 → 102 / 103 (−14%) |
| 90k | 89.4–89.6 all | 9.87 / 8.02 | 31.6 / 14.9 | 57.8 / 44.2 | 4.99 / 4.21 | 96 / – → 88 / 90 (−7%) |
| 105k | 104.8–104.9 all | 28.0 / 14.7 | 174 / 37.0 | 84.1 / 145 | 4.84 / 5.99 | 81 / 82 → 80 / 77 |
| 120k | 115.9/118.7 · 112.6/118.8 · 112.9/104.3 · 118.8/118.8 | 3290 / 50.9 | 4278 / 587 | 4150 / 11723 (530 errors) | 29.7 / 6.17 | 74 / 72 → 70 / 71 |
(sync 90k r2 CPU window lost: one node probe failed, BAD_WINDOW; latency unaffected.) Pool size does not change
CPU per read (±2% at every rate).

**Capacity** (highest rate with p99 < 4 × sync's 50k p99 in both rounds; reference = mean of sync's two 50k p99s,
6.14 ms → bound 24.6 ms): sync 90k, sync512 70k, sync1024 50k, async 105k. With each round's own reference
(r1 34.2 ms, r2 14.9 ms): sync 105k, sync512 90k, sync1024 50k, async ≥ 120k (top rate tried). Same ordering either way.

### Verdict (pre-registered rule)
- **max(cap512, cap1024) < cap_sync → the request pool is not the cap.** Raising it from 128 to 512/1024 makes sync
  *worse* (p99 2–8× higher at 70–105k, collapse earlier, errors at 120k): more parked threads on 3 vCPUs adds
  scheduler contention, not capacity. The parked-thread / Little's-law explanation in §7 is refuted on this rig.
- **The capacity gain stands as R1's, but it is smaller than §7 claimed:** +17% (90k → 105k) by the pooled bound,
  ≥ +14% (105k → ≥ 120k) by per-round bounds — not "≥ +50%". This session's sync held to 105k where §7's sync
  collapsed at 90k (different instances). Saturated *throughput* is nearly equal (≈ 119k both at 120k, 9 cores busy);
  the gain is latency under load (p99 5–6 ms vs 15–28 ms at 105k; 6–30 ms vs 51–3290 ms at 120k).
- **Below the knee R1 replicates and is larger than §7:** CPU per completed read −14…−19% at 50–70k, −7% at 90k;
  p99 −50…−55%. Caveat (state-assessment §2.0): nodes are 68–85% busy at 50k, so part of this is spin/wake
  overhead on oversubscribed 3-vCPU nodes, not per-read work.
- **L 125k:** async p99 1.61 / 1.69 ms vs sync 1.66 / 1.73 ms; CPU 36.7 / 37.3 vs 37.5 / 38.1 µs → within bounds in
  both rounds. §7's +0.27 ms miss was noise.

### Corrections to §7 (from `../state-assessment/findings.md` §2.4)
- §7's "rate" is offered, not completed. Sync at 120k completed ≈ 96k/s on that box, so "CPU/read converges at
  saturation" compared different completed rates; and "capacity ≥ +50%" compared async's top tested rate with sync's
  p99-defined knee. By completed throughput §7's gain was ≥ +24%; this session's latency-bounded gain is +14–17%.
- The Little's-law estimate (128 ÷ 1.5 ms ≈ 85k/s) is per coordinator, ≈ 256k/s for the cluster, so it could not
  explain a 90k knee — consistent with this control's result.
