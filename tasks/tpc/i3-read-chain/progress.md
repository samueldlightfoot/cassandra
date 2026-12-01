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
- 2026-11-13: committed 128a353692 (code+tests) and 03440cb841 (notes). Gate pre-registered in task_plan (Gate run).
  Rig copied to rig/ (sync/async arms, async counters, ResumeOnce jar check, master Q+L cells). Jar md5
  6af5fcf8… shipped to orchestrator tpc-orch (cpx22, 65.109.7.100) + its Hetzner key `tpc-orch` + token.
  master.sh launched 10:24Z, watchdog teardown at +12600 s (~13:54Z). Results → orch
  /root/work/cassandra/tasks/i3-read-chain/results; Mac job fetches to results/orch-run/.
  AFTER: verify TEARDOWN VERIFIED, delete tpc-orch + key `tpc-orch`, verify.
- 2026-11-13: gate run done 10:24–12:09Z (Q ×2, L ×2, all rc=0); teardown verified; tpc-orch + key deleted
  and verified (only mac-ed25519 key remains). Verdict in findings §7: Q passes (CPU −4…−9%, p99 −55…−70% at gate
  steps; sync collapses ≥90k, async holds p99 ≤19 ms to 120k); L CPU-neutral, one p99 miss (+0.27 ms at 125k r2).
  Next: config control — sync with native_transport_max_threads raised.
- 2026-11-29: request-pool size control (task_plan "Config control", pre-registered). Added arms sync512/sync1024
  (arm.sh) + per-arm NTR MaxPoolSize check (ab3.sh). Same jar md5 6af5fcf8, stress d2397861. Orchestrator
  tpc-orch cpx22 5.222.28.203 + Hetzner key `tpc-orch`; master.sh launched 10:00Z, watchdog +15600 s (~14:20Z).
  AFTER: fetch /root/work/cassandra/tasks/i3-read-chain/results/{qn-*,ln-*} + /root/*.log, verify TEARDOWN
  VERIFIED, delete tpc-orch + key `tpc-orch`, verify.
- 2026-11-29: config control done 10:00–12:08Z, all arms proved NTR size, teardown verified; results fetched to results/ntr-run/ (incl. old jar 6af5fcf8). Verdict → findings §8 (+ §7 corrections).
