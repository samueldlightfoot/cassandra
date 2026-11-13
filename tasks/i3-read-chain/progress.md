# Progress — I3 read chain (R1)

- 2026-11-09 — Draft plan + code map written (findings.md, task_plan.md); not approved, no code changed.
- 2026-11-11: R1 open questions answered (see task_plan Decisions). Ready to start coding R1 next session.
- 2026-11-13: plan approved. Step 0 built (uncommitted): ReadCallback.whenSignalled() (lazy promise, completed in signal()), verdict(signaled, warnings) extracted from awaitResults (which now delegates), CoordinatorWarnings.current()/update(map,…). ReadExecutorTest 8/8 (4 new incl. 2000-iteration signal/register race), DigestResolverTest 6/6. Independent plan critique running before Step 1.
- 2026-11-13: critique folded in as amendments A1–A12 (task_plan). Step 0 simplified: verdict(signaled) uses thread-local warnings, no CoordinatorWarnings API. ReadExecutorTest 8/8.
- 2026-11-13: Steps 1+3 built together (uncommitted), flag `cassandra.tpc.async_coordinator_reads`:
  - Design: sends + speculation timer + one deadline timer on the request thread; when every handler signals or
    the deadline passes, ONE task on requestExecutor (captured ExecutorLocals + shared CoordinatorWarnings) runs
    the rest of today's fetchRows non-blocking-await (verdict), incl. sync digest-mismatch repair (A5), then
    completes the future whose listeners build the rows. All signalled at send → finish on the calling thread.
  - StorageProxy.readAsync/readRegularAsync, fetchRows split into startReads/finishReads, readRegular metric
    helpers shared; AbstractReadExecutor.scheduleAdditionalReplicas/closeSpeculation/collectResponses;
    ReadQuery/QueryPager executeAsync/fetchPageAsync defaults (sync) + overrides for single-partition commands,
    groups, AbstractQueryPager; SelectStatement.Execution shared by execute/executeAsync.
  - Counters: AsyncReadsImmediate, AsyncReadsResumed, CqlInlineReadsResumed (ClientMetrics group).
  - AsyncCoordinatorReadTest (3 nodes RF=3, native driver): 4/4 pass in 96 s — ONE/QUORUM/ALL × point,
    multi-page (fetch 10 of 25), LIMIT, IN, simple stmt, missing key; digest mismatch → BLOCKING RR repairs all
    replicas; dropped READ_REQ → ReadTimeout in 0.9–5 s + timeouts metric; speculation around a silent replica.
    Node logs: no ERROR/AssertionError.
- 2026-11-13: regression green — CqlInlineReadTest 2/2, ReadRepairTest 11/11 (1 skip), ReadSpeculationTest 1/1,
  ReadFailureTest 1/1, ShortReadProtectionTest 360/360, PagingTest 2/2, SimpleReadWriteTest 40/40,
  CoordinatorReadLatencyMetricTest 3/3, ReadDigestConsistencyTest 1/1; unit ReadExecutorTest, DigestResolverTest 6,
  DataResolverTest 32, BlockingReadRepairTest 9, ReadRepairTest 7.
- Added: ReadExecutorTest 11/11 (scheduled speculation fires; deadline-before-speculation → ReadTimeout, no
  AssertionError, nothing sent after close; never-speculating counts unanswered-at-threshold only).
  AsyncCoordinatorReadTest 6 tests incl. inline+async (inline reads finish immediately, 0 resumed, 0 inline-resumed)
  and warnings/tracing (unpaged IN(3) with tombstones → 3 client warnings via resumed path; digest-mismatch trace
  event present), defensive coordinator-warnings checks on for the class.
- Two test-only fixes on the way: snitch can skip the local replica (timeout acks may be 0); inline test uses a
  key-only query (see findings §6).
- 2026-11-13: independent patch review — core sound (no hang/double-completion/leak; flag-off identical). Fixed:
  topK async read used the pre-downgrade CL; speculation timer now runs under the request's ExecutorLocals and
  catches throwables; Accord/coordinator-behind retry on an inline (event-loop) read moves to the request pool
  (RequestContext helper, shared with resume); readRegular latency excludes request-pool queue time.
  Accepted: deadline timer on the channel event loop is lost if the loop shuts down first (shutdown only; same as
  the async write path). Not tested: topK fix (needs SAI vector index).
  After fixes: ReadExecutorTest 11/11, AsyncCoordinatorReadTest 6/6, CqlInlineReadTest 2/2, ReadSpeculationTest 1/1;
  checkstyle main clean apart from 3 pre-existing.
