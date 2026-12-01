# Task plan — I3 read chain (R1): async coordinator for reads

**APPROVED 2026-11-13** (decisions below). Inputs: findings.md (this folder); design-async-coordinator.md §0–§9; increments.md R1 row; design-target.md §11 D8.

## Goal
Remove the parked coordinator (NTR) thread from single-partition reads: the read chain becomes futures completed by
replica responses / timers. Prerequisite for R2/R3 (suspend instead of block on the arrival thread).

## Fixed constraints
- Flag `cassandra.tpc.async_coordinator` (CassandraRelevantProperties, read-once static final, default false). Flag-off = this branch's current read path byte-for-byte (SelectStatement keeps the default sync `executeAsync`).
- Async medium: in-package AsyncPromise/AsyncFuture (Netty-aligned). No CompletableFuture/RxJava.
- Exactly-once completion via trySuccess/tryFailure; every failure becomes a response (never a hung promise).
- No continuation parks or runs a local read inline: local legs reachable from a continuation use `execute()`, never mEI.
- Work that may land on the netty loop never throws (null-returning lookups, try/catch → sync fallback).
- RF=3 correctness at ONE/QUORUM/ALL is mandatory; RF=1-only evidence does not count.
- No wire/persistent format change; no new error codes; no new metric `type` (reuse registered groups).
- Comments/commits self-contained: no phase/increment codenames.

## Scope (predicate, evaluated on NTR inside SelectStatement.executeAsync)
IN: single-partition SELECT (Group size 1, or unpaged multi-key), CL not SERIAL/LOCAL_SERIAL/NODE_LOCAL, not virtual / local-system, no index query plan, no aggregation/GROUP BY/topK, non-Accord table (`splitReadsIntoAccordAndNormal` returns no Accord reads), built-in QueryHandler.
OUT (sync path, unchanged): SERIAL, range, paged IN (MultiPartitionPager), aggregation, filtering/RFP queries, Accord, custom QueryHandler.

## Plan amendments from the independent critique (2026-11-13) — these OVERRIDE the step text below
Order is now **0 → 1 → 3 → (2 optional)**.
- A1 Verdict runs only on the consuming thread (NTR fast path, or the materialization task with the request's
  warnings restored). The chain carries only `signaled` (true / deadline passed). No off-thread warnings API.
  (IN(N) completes N callbacks on N response threads; a shared HashMap would race.)
- A2 One helper `runOnRequestExecutor(ctx, task)`: requestExecutor.execute with the captured ExecutorLocals,
  CoordinatorWarnings.restore before and captureAndClear after. Used by materialization AND every sync fallback.
- A3 Every continuation body runs under the captured ExecutorLocals (tracing; responses carry no trace state).
- A4 Deadline task: exception-safe (try → tryFailure in finally), runs the real verdict path on the consumer.
  `SpeculatingReadExecutor.onReadTimeout`'s `assert speculated` must become a check (deadline can beat the
  speculation timer under QUEUE start time). Unit test that ordering.
- A5 Digest mismatch and retriable failures: hop to requestExecutor (A2) and run today's sync
  startRepair/maybeSendAdditionalDataRequests/awaitReadRepair there. Step 2 (async repair) only if the gate
  shows mismatch cost. Drops the Stage.READ flag branch at AbstractReadRepair:102.
- A6 One deadline per command chain (absolute deadline is shared).
- A7 Inline-read interplay: counter, not assert (a dropped past-deadline local leg legitimately takes the slow
  path, which no longer parks the loop). Fast-path check after executeAsync(), before any timer allocation;
  compose with map/flatMap only, so Dispatcher's done-future fast path still hits.
- A8 Speculation timer keeps all three guards (AbstractReadExecutor:263-287) and fires immediately if the
  threshold has passed; NeverSpeculating: no timer, increment at completion under the same guards.
- A9 A/B arm (inline materialization) only when digest-match AND QueryEvents has no listeners AND locals
  installed; else hop.
- A10 Metrics: clock starts before getReadExecutor; sync throws become failed futures after marking; same
  exception→metric mapping as readRegular.
- A11 Predicate: statement checks shape + CL only; StorageProxy.readAsync returns the sync path for
  SERIAL/Accord/denylist.
- A12 Tests add: IN(N) with tombstone warnings flag-on; deadline-before-speculation; defensive-checks
  property on; grep dtest logs for AssertionError / swallowed listener errors; trace ROW for digest mismatch.
  The in-JVM executeAsync().get() switch bypasses Dispatcher, so native-driver dtests are the only
  thread-local evidence.
- Claim fix: flag-off is behaviourally identical, not byte-identical: Step 0 adds one volatile read per signal.
- Accepted drift: verdict now runs when the consumer runs, after signal; a response landing in that gap can
  still flip failure→success as today (same as the NTR wake window). Documented, not tested.
- Rejected: replacing `condition` with an AsyncPromise (critique #7). The lazy promise re-checks the signal after
  registering (race-tested 2000×) and costs flag-off one volatile read, not a CAS.

## Phases (each a separately committable unit)

### Step 0 — ReadCallback promise + verdict (no flag; inert)
- [x] `ReadCallback` gains a lazily created promise completed where `condition.signalAll()` fires (`:242`, `:281`); blocking `awaitResults` unchanged for sync callers.
- [x] Extract the `awaitResults` body (`:144-213`) into `verdict(signaled, warningsState)`: pure except for writes to a passed-in warnings state (no thread-locals).
- [x] `CoordinatorWarnings`: API to take a reference to the current request's state without clearing it, so the chain can update the same map off-thread.
- [x] Unit tests: promise completes once on success / on failure quorum / on concurrent response+failure; verdict parity with awaitResults over the same inputs.

### Step 1 — async fetchRows for one command (flag-gated, not yet reachable from CQL)
- [x] `AbstractReadExecutor.awaitResponsesAsync()`: promise + deadline timer on `requestTime.timeoutScheduler()` (event loop; fall back to `scheduledFastTasks`), cancelled on completion. Deadline task is the timeout authority (covers DroppableRunnable silent drops).
- [x] Already-complete fast path: if the callback is done when queried (local mEI inline, RF=1/CL ONE), no promise and no timer (mirror AWRH.outcome `:179-190`).
- [x] Speculation (B1): SpeculatingReadExecutor → one-shot timer at `startedAt + sampleLatency`; on fire, if incomplete → existing send logic (`:336-371`, messaging only). NeverSpeculating → no timer: increment `speculativeInsufficientReplicas` at completion if completion came after the threshold (same semantics). `onReadTimeout` metric on the timeout branch.
- [x] `StorageProxy.fetchRowsAsync` (single command; unpaged multi-key = allOf in index order) + `readRegularAsync` keeping metric semantics: same exception→metric mapping as `:2970-2993`, latency spanning the same work as today (send → result ready, excluding close-time repair).
- [x] Unit tests (ReadExecutorTest style, fake messaging): timeout fires once; late response after timeout ignored; speculation fires/doesn't; no timer allocated on the fast path.

### Step 2 — digest mismatch chain
- [ ] On mismatch: `startRepair` with the repair read's self leg via `Stage.READ.execute` when flag-on (`AbstractReadRepair:100-103`).
- [ ] `maybeSendAdditionalReads` (B3) → one-shot timer; `awaitReads` (B4) → repair ReadCallback promise + deadline; result = `dataResolver.resolve()` (lazy; SRP/repair writes run later during materialization).
- [ ] Timeout on repair read maps to the same `ReadTimeoutException(…, true)` as `:483`.
- [ ] Retriable failures (RetryOnDifferentSystem / CoordinatorBehind): complete by re-running the sync `dispatchReadWithRetryOnDifferentSystem` on `requestExecutor` (rare; no async retry loop).

### Step 3 — CQL entry + materialization (flag on = feature live)
- [x] `SelectStatement.executeAsync` override: predicate → async; else `super`. Unpaged branch (`:427-430`) and SinglePartitionPager branch (`AbstractQueryPager.fetchPageAsync`, pager state updated on close exactly as `:647-648`).
- [ ] Materialization: result future already done on the dispatch thread → materialize inline (no hop). Otherwise submit `processResults` + `ClientRequestSizeMetrics` to `requestExecutor` with the request's captured ExecutorLocals and warnings state (SEP submit would otherwise propagate the RR thread's replica locals). Close-time repair waits (B5/B6) and SRP (B7) run there — lawful, park-licensed.
- [x] Expose `requestExecutor` (Dispatcher package-private) via a narrow accessor.
- [x] Interaction with `cql_inline_reads`: inline-eligible reads complete synchronously → fast path; assert/counter if an inline read ever takes the hop.
- [ ] dtests (below) green flag-on and flag-off; `ant check`; clean rebuild of test classes before push.

### Deferred (explicitly not R1)
- Async read repair writes (B5/B6): needs `BlockingPartitionRepair` to complete its AsyncFuture in `ack` + timer for additional writes + staged materialization. → after R1, only if the gate or R3 needs it.
- Park guard, ops limiter, QueryEvents offload on the write half (pre-existing gaps of the landed write path).

## Test plan
- Unit: Step 0/1/2 items above; existing `ReadExecutorTest`, `DigestResolverTest`, `DataResolverTest`, `repair/*` green.
- New in-JVM dtest `AsyncCoordinatorReadTest` (native driver, NonBlockingWriteDispatchTest template; 3 nodes, RF=3; class-level flag): correctness at ONE/QUORUM/ALL (prepared/simple, unpaged/multi-page/LIMIT/unpaged IN); digest mismatch → RR result + replica repaired + `repairedBlocking`; mismatch + SRP; speculation ALWAYS and fixed-ms with dropped replica (`speculativeRetries`); repair-read speculation; timeout via dropped READ_REQ (exception within deadline + small slack; `Dispatcher.isDone()` true after); silent local-leg drop via ByteBuddy; tombstone abort → READ_FAILURE; warnings delivered; tracing ×N; ClientRequest Read + coordinatorReadLatency counts; excluded shapes correct.
- Test-only switch in `CoordinatorHelper` to execute via `executeAsync(...).get()` when the flag is on, then run ReadRepair*, ReadSpeculationTest, ReadFailureTest, ShortReadProtectionTest, PagingTest, TimeoutAbortTest, thresholds/* flag-on.
- Multi-node dtests run on macOS in-JVM only with loopback aliases (127.0.0.2/3); else Linux/CI. Verify `Tests run:` count and fresh XML mtime — never BUILD SUCCESSFUL alone.

## Pre-registered perf gate (copied from increments.md R1 — fixed before code)
**Flag-off byte-identical; RF=3 dtests at ONE/QUORUM/ALL; CPU/read and p99 ≤ SEDA at 50/80/95% of a CPU-confined knee.**
Harness pins: same jar, flag toggled by restart, order off/on/on/off; CPU = JVM utime+stime from /proc ÷ reads served; Cassandra CPU-confined, NIC IRQs off its cores, loadgen off-box; knee measured first (sweep rate + concurrency); latency from per-request HDR, first seconds trimmed; config pins per increments.md §0. Workload must exercise the async path (RF=3 QUORUM, multi-node); a single-node RF=1 cell completes synchronously and proves nothing. Micro counters: share of reads taking the async path vs fast path, materialization hops, RR pool pending/age, timeouts.

## Risks
1. R1 alone may not cut CPU (same wake count + promise/timer allocs); gate is non-regression — likely tight.
2. Thread-local leaks (warnings/abort/trace) on completion threads — lesson 2026-07-13 class; only repeated live-path dtests catch it.
3. Existing dtests bypass the async path; without the harness switch coverage is illusory.
4. Two timers per QUORUM read on the event loop (speculation + deadline) — schedule/cancel churn could cost CPU; fallback is a single re-arming timer.
5. Digest computation now runs on REQUEST_RESPONSE (CPU ∝ response size) — large partitions could pressure the RR pool.

## Decisions (user, 2026-11-11)
1. Materialization: `requestExecutor` default (one hop) + an A/B arm materializing inline on the completing thread.
2. Read-repair writes stay blocking on `requestExecutor` in R1; B5/B6 deferred.
3. Ops limiter deferred again.
4. Gate rig: 3-node RF=3 cloud cluster; workloads QUORUM (primary) + LOCAL_ONE (inline non-regression).
5. No trunk comparison in R1: flag-off vs flag-on, same build.

## Open questions (resolved above; kept for context)
1. Materialization on digest match: spec = always `requestExecutor` (one hop); alternative = inline on completing thread (safe for the match path, saves a wake, D8-aligned, but adds CPU/FQL to RR). Recommend spec default + measured A/B arm.
2. Accept blocking read-repair writes on `requestExecutor` in R1 (defer B5/B6)?
3. Defer the ops limiter again (write half shipped without it; gate ≤95% doesn't exercise it)?
4. Gate rig: 3-node RF=3 cloud cluster shape; is RF=3 QUORUM the only read workload?
5. Should "flag-off" ever be compared to trunk (would require flagging the landed async write path too)?

## Review
- Model: Opus build; Fable critique of this plan once and of the patch once (exactly-once/timer/locals code).

## Gate run (pre-registered 2026-11-13, before any data)
Rig: as tasks/tpc/inline-reads-rf3 (3 × ccx23, Cassandra on 3 vCPU each, IRQs off its CPUs, RF=3, token-aware client,
ccx53 loadgen, 3 procs, RPS on; CPU = node-timed JVM ticks ÷ client rate). Same jar; arms by restart:
`sync` = inline reads on, async off; `async` = inline reads on, async on. Order sync, async, async, sync.
Unattended on an orchestrator (rig/master.sh); smoke must show AsyncReadsResumed > 0 on every node at QUORUM.
- **Q (primary): QUORUM**, memtable-resident, rates 50/70/90/105/120k. Knee = the `sync` arm's highest rate with
  p99 < 4× its 50k p99 (both rounds); gate steps = the rates nearest 50/80/95% of that knee.
- **L (non-regression): LOCAL_ONE**, rates 125/200/240/300k (inline reads finish immediately in both arms).
- **Pass:** at every gate step, both rounds, `async` CPU/read ≤ `sync` + 2% and p99 ≤ `sync` + 10%; L at every rate
  within the same bounds. (2% ≈ the round-to-round spread seen on this rig; R1 is expected CPU-neutral.)
- **Fail → classify, not kill:** a CPU regression above 2% at QUORUM means the promise/timer/hop overhead must come
  down before R2; record where (allocation profile) before any redesign.
- Also reported (not gated): thread switches/read, AsyncReadsImmediate vs Resumed share, saturated throughput.
- Not in this run: the inline-materialization A/B arm (decision 1) — not built; the async path always builds rows
  on the thread that resumes the read.

## Config control: request-pool size (pre-registered 2026-11-29, before any data)
Question: is the ≥50% QUORUM capacity gain from async reads (§7) R1, or a request pool sized too small for a
parked-thread coordinator (128 Native-Transport-Requests threads × ~1.5 ms ≈ 85k/s)?
Rig, jar (md5 6af5fcf8), rates, fill and CPU method exactly as the Gate run. New arms: `sync512` / `sync1024` =
`sync` with `native_transport_max_threads` 512 / 1024. ab3.sh positively checks each node's NTR MaxPoolSize
(128 / 512 / 1024) after every restart; a mismatch aborts.
- **Q:** QUORUM, 50/70/90/105/120k, order `sync sync1024 async sync512 sync512 async sync1024 sync`.
- **L:** LOCAL_ONE at 125k only, `sync async async sync` (re-test of the §7 p99 miss).
- **Capacity** of an arm = highest rate whose p99 < 4× this session's `sync` 50k p99 in both rounds.
- **Verdict:**
  - max(cap512, cap1024) ≥ cap_async → the capacity gain is a pool-size artifact; withdraw the capacity claim
    (operators can tune it). R1 keeps only what survives below the knee.
  - max(cap512, cap1024) = cap_sync → the pool is not the cap; the capacity gain stands as R1's.
  - between → partial; report the fraction of the gap a pool size closes.
  - Below the knee (50k, 70k): R1's −4…−9% CPU/read and lower p99 must replicate vs `sync` in this session, and
    are reported against the large-pool arms too (does a bigger pool cost CPU or switches?).
  - L125k: async p99 ≤ sync + 10% in both rounds → the §7 miss was noise; otherwise a real low-load regression.

- [x] Config control run 2026-11-29 → findings §8: pool size is not the cap (bigger pools worse); R1 capacity gain +14–17% (not ≥ +50%); below-knee CPU −14…−19%, p99 −50…−55%; L125k miss was noise.
