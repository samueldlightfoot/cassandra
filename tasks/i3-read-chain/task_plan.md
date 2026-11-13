# Task plan — I3 read chain (R1): async coordinator for reads

**DRAFT — not approved.** Inputs: findings.md (this folder); design-async-coordinator.md §0–§9; increments.md R1 row; design-target.md §11 D8.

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

## Phases (each a separately committable unit; flag-off byte-identical checked at each)

### Step 0 — ReadCallback promise + verdict (no flag; inert)
- [ ] `ReadCallback` gains a lazily created promise completed where `condition.signalAll()` fires (`:242`, `:281`); blocking `awaitResults` unchanged for sync callers.
- [ ] Extract the `awaitResults` body (`:144-213`) into `verdict(signaled, warningsState)`: pure except for writes to a passed-in warnings state (no thread-locals).
- [ ] `CoordinatorWarnings`: API to take a reference to the current request's state without clearing it, so the chain can update the same map off-thread.
- [ ] Unit tests: promise completes once on success / on failure quorum / on concurrent response+failure; verdict parity with awaitResults over the same inputs.

### Step 1 — async fetchRows for one command (flag-gated, not yet reachable from CQL)
- [ ] `AbstractReadExecutor.awaitResponsesAsync()`: promise + deadline timer on `requestTime.timeoutScheduler()` (event loop; fall back to `scheduledFastTasks`), cancelled on completion. Deadline task is the timeout authority (covers DroppableRunnable silent drops).
- [ ] Already-complete fast path: if the callback is done when queried (local mEI inline, RF=1/CL ONE), no promise and no timer (mirror AWRH.outcome `:179-190`).
- [ ] Speculation (B1): SpeculatingReadExecutor → one-shot timer at `startedAt + sampleLatency`; on fire, if incomplete → existing send logic (`:336-371`, messaging only). NeverSpeculating → no timer: increment `speculativeInsufficientReplicas` at completion if completion came after the threshold (same semantics). `onReadTimeout` metric on the timeout branch.
- [ ] `StorageProxy.fetchRowsAsync` (single command; unpaged multi-key = allOf in index order) + `readRegularAsync` keeping metric semantics: same exception→metric mapping as `:2970-2993`, latency spanning the same work as today (send → result ready, excluding close-time repair).
- [ ] Unit tests (ReadExecutorTest style, fake messaging): timeout fires once; late response after timeout ignored; speculation fires/doesn't; no timer allocated on the fast path.

### Step 2 — digest mismatch chain
- [ ] On mismatch: `startRepair` with the repair read's self leg via `Stage.READ.execute` when flag-on (`AbstractReadRepair:100-103`).
- [ ] `maybeSendAdditionalReads` (B3) → one-shot timer; `awaitReads` (B4) → repair ReadCallback promise + deadline; result = `dataResolver.resolve()` (lazy; SRP/repair writes run later during materialization).
- [ ] Timeout on repair read maps to the same `ReadTimeoutException(…, true)` as `:483`.
- [ ] Retriable failures (RetryOnDifferentSystem / CoordinatorBehind): complete by re-running the sync `dispatchReadWithRetryOnDifferentSystem` on `requestExecutor` (rare; no async retry loop).

### Step 3 — CQL entry + materialization (flag on = feature live)
- [ ] `SelectStatement.executeAsync` override: predicate → async; else `super`. Unpaged branch (`:427-430`) and SinglePartitionPager branch (`AbstractQueryPager.fetchPageAsync`, pager state updated on close exactly as `:647-648`).
- [ ] Materialization: result future already done on the dispatch thread → materialize inline (no hop). Otherwise submit `processResults` + `ClientRequestSizeMetrics` to `requestExecutor` with the request's captured ExecutorLocals and warnings state (SEP submit would otherwise propagate the RR thread's replica locals). Close-time repair waits (B5/B6) and SRP (B7) run there — lawful, park-licensed.
- [ ] Expose `requestExecutor` (Dispatcher package-private) via a narrow accessor.
- [ ] Interaction with `cql_inline_reads`: inline-eligible reads complete synchronously → fast path; assert/counter if an inline read ever takes the hop.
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
