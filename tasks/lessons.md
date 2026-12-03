# Lessons

## Performance attribution: measure before you conclude, verify magnitude within bounds
2026-07-12, I1 single-node A/B. I predicted i1 would be "neutral within noise," then when the
data showed +28.5pp CPU I attributed it to "a dispatch hop" — twice stating a mechanism without
measuring it. User: "I can't see that being the cause for 30% more CPU" and "verify all your
conclusions with real numbers and data to ensure within expected bounds." The dispatch-hop story
was ~6× too small (a context switch is ~1-5µs → ~4pp, not 28pp). Rules:
- **Never state a performance cause or magnitude from code-reading/intuition alone.** Attribution
  requires a profile (async-profiler A/B), a decomposition (mpstat %usr vs %sys), or a counter
  (vmstat cs/s). "It's probably X" about CPU/latency is a hypothesis, label it as one.
- **Sanity-check the arithmetic before asserting.** +28pp on 12 cores = +3.4 cores = ~19µs-CPU/op.
  Ask "does my proposed cause plausibly cost that much?" If a single context switch can't, the
  story is wrong or incomplete — keep digging (it was a park/unpark *rendezvous per write* +
  condition machinery, ~19% futex/unpark + 16.5% WaitQueue.signal, all profiler-verified).
- **The subagent can be confidently wrong too** — it claimed "MutationStage + Shard oversubscription"
  but tpstats showed MutationStage idle (1 completed). Verify a load-bearing subagent claim against
  live state before building on it.

## Never `pkill -f CassandraDaemon` (or any `-f <pattern>`) in an SSH command whose own text contains the pattern
2026-07-12, I1 profiling. Ran `pkill -9 -f CassandraDaemon` inside an `ssh root@rig '...'` command.
`-f` matched the remote SSH shell's own argv (which literally contained "CassandraDaemon") and killed
the session (exit 255) mid-restart, taking cassandra down without relaunching. Already documented in
agent-common gotchas + methodology §10; I hit it anyway. Rule: over SSH, use a **self-excluding**
pattern `Cassandra[D]aemon` (the bracket makes the regex match the process but not the literal
command text), or `pgrep -x`/resolved-PID kill. This applies to EVERY `pkill -f` run over SSH.

## Explainers: a threshold is not explained until you name what it bounds
2026-07-08, TPC Phase 2 G1 explainer. First draft said "that is the 70%: most of the box
from one core" — user: "not sticking... what is, specifically? if we hit 63% and are cpu
bound, why is that an issue?" A gate number is only explained when you state (1) the
specific scenario it bounds (here: the hot-partition-on-one-shard regression, NOT box-wide
throughput — box-wide the number doesn't matter at all), (2) what concretely happens on
each side of the line (helper pool vs pure shard model), and (3) why the measured failure
mode matters (bench = ring's best case; a real shard's core is mostly query work).
Rule: before writing "that's why X%", ask — in which scenario does the system regress if
this number is missed, and who pays? If the answer isn't in the doc, the number is
decoration. Applies to every gate/SLO/threshold writeup, not just HTML explainers.

## Never paste chat-register prose into a learning doc
2026-07-08, same explainer, second correction ("these two paragraphs are just difficult to
read"). The patched paragraphs were my chat summary pasted in: 35-40-word sentences, 5+
referents each, freshly minted abstractions standing for whole earlier arguments ("the
deleted cost class", "the compromise shape"), and the key arithmetic buried mid-sentence.
Chat register maximizes propositions per word; teaching register minimizes retrievals per
sentence. They are opposites — re-expand before porting. Codified as story-explain SKILL.md
rule 10 with the evidence (Kintsch & Keenan 1973, Haviland & Clark 1974, Cowan 2001).

## Phase closeout must stop the phase's monitors — and monitors must emit on poll failure
2026-07-09, TPC Phase 2→3 transition. Two persistent rig-watching monitors (fio + JMH
sweep) were still "running" a day after both sweeps completed. Double failure: (1) the
phase-closeout/handoff ritual archived data and wrote docs but never TaskStop'd the
monitors it had armed; (2) the monitors were designed to self-exit on 'SWEEP COMPLETE',
which WAS in both logs — they were wedged because the poll loop hides SSH failure
(`|| { sleep 60; continue; }`), so a dead credential/network path loops silently forever,
indistinguishable from "still watching". Rules: (a) phase closeout checklist includes
"stop every monitor this phase armed" — self-terminating design is not proof of
termination; (b) poll loops must emit after N consecutive poll FAILURES (not just log
staleness) — extends [monitor silence is not success] to the transport layer.

## A benchmark tool's control flags: read the source before theorizing (and one process)
2026-07-10, TPC 4.1 stress baseline. Lost 4h+ (8h+ across sessions) mis-driving
cassandra-easy-stress: passed `--rate` alongside `--maxwlat/--maxrlat` (the latter is an
optimizer that CONTROLS the rate to a latency SLO — passing `--rate` too hand-drives it and
defeats it), stacked 3 processes (3 uncoordinated optimizers on shared client cores →
stall), and inherited a handoff/memory full of FALSE "tool delivers only 0.1-0.25× of
offered" numbers (actually ~0.94 in the clean regime; the low figures were a skewed-dataset
+ client-side-measurement artifact). Root fixes: (1) for latency-defined saturation use ONE
process + `--maxwlat/--maxrlat` ALONE, no `--rate`, measured server-side; (2) benchmark on a
FRESH dataset; (3) never over-drive `--rate` (shared-RateLimiter busy-spin collapse: delivered
DROPS, latency = CO noise). Meta-rule: when a tool behaves "weirdly", read its source
(RateLimiter/optimizer/metrics units) BEFORE running more experiments — I confirmed
`--maxwlat` is in ms, is CO-corrected, and only adjusts when utilization ≥0.9 in ~15 min of
reading, after hours of black-box probing. And correct the memory/handoff that propagated the
false model, or the next session repeats it. Runbook: phase-4-poc/STRESS-RUNBOOK.md.

## Don't compress a "generalization" caveat into a "no-benefit" claim (2026-07-10)
Wrote that a 6-physical-core box makes TPC "barely matter" / load box was "the wrong spend."
Overreach: I took a red-team subagent's *generalization* point (6-core single-NUMA won't show
many-core/NUMA scaling) and inflated it into TPC being *not beneficial* at low core count —
which the project's OWN docs contradict (`effort.md:83-84`: the per-shard lock / global
cachelines / parked-coordinator are a tax "at every core count, growing with core counts";
`increments.md:103`: benefit measured directly via JMX contended-puts, gate = the loaded tail).
Rules:
- Distinguish EXISTENCE of an effect from its MAGNITUDE/generalization. "Muted at small scale"
  ≠ "absent." Say which one you mean; they lead to opposite decisions (don't-bother vs
  conservative-lower-bound).
- Before asserting where a system's benefit does/doesn't appear, GROUND it in the project's own
  stated mechanism + gate (grep the design docs), not abstract reasoning or a subagent's
  compressed verdict. Subagent conclusions are inputs to verify, not facts to relay.
- A benefit that is load-gated (shows under contention) is not core-count-gated. Cassandra TPC's
  PoC lever (lock/cacheline contention under load) is present at 4-6 cores; low load can even
  REGRESS (routing-hop crossover) — so measure the loaded tail, not sub-knee.

## Check the load tool's concurrency default before blaming the box (2026-07-10)
Spent the session concluding a single stress process "caps ~100k" and needing multi-process /
off-box to drive Cassandra. The real cause: `cassandra-easy-stress --concurrency` defaults to
100 (a per-thread in-flight semaphore). Little's law: throughput = in-flight ÷ latency, so 100
in-flight ≈ 100k at ~1ms — a self-imposed cap, not the box/tool/connections. Raising it to 3000
let ONE off-box process hit 253k @ Cassandra 97%. Rules:
- For any load generator, FIND AND CHECK the concurrency/in-flight/pool-size knob and its DEFAULT
  before concluding a throughput ceiling. Read the tool's `--help` + source param defaults early.
- Distinguish the RATE limiter (`--rate`, offered) from the CONCURRENCY limiter (in-flight).
  A low in-flight cap throttles delivery no matter how high `--rate` is.
- When a user is "baffled" by a workaround (here: multi-process), treat it as a strong signal to
  re-derive the mechanism from source, not to defend the workaround.
- The off-box decision was still right (clean isolation), but justify it by isolation, not by a
  per-process throughput cap that didn't exist.

## Code comments must be self-contained — no task-doc refs or internal codenames (2026-07-10)
Wrote source comments referencing the planning docs ("TPC I0", "I1 step 2", "design-target §5/§9",
"poc-criteria §5", "increments.md §2"). User: "stop adding comments with 'TPC I0' — these docs won't
be committed with the code." The `tasks/` planning folder is NOT part of the committed repo, so any
comment pointing at it (or at a program-internal increment codename) is a dangling reference to a
future reader of the codebase. Rules:
- A committed code comment must stand alone. Explain the WHY in terms of the code/system itself
  (behaviour, invariant, hazard), never "see design-target §X" or "I0/I1/increment N".
- Drop program/planning codenames entirely from source: not "TPC I0", not "the PoC gate", not
  "(D6's discriminator)". Those belong in `tasks/*.md`, which ships separately.
- When translating a plan into code, actively rewrite each rationale from doc-speak into
  self-contained prose. The plan's shorthand is for me; the comment is for the next maintainer.
- Same rule for commit messages and public Javadoc.

## Commit messages: no phase/increment numbers (2026-07-12) — REPEAT OFFENSE
Despite the rule above, wrote commit subjects like "I5 Phase B1: ...", "I5 Phase B3: ...", and
"Planning notes: I5 Phase B2 ...". User: "you've put phase numbers in commit messages again." The
phase/increment taxonomy (Phase A/B/C, B1/B2/B3, I5, I1, TPC I0, D6) lives ONLY in `tasks/` and is
meaningless to any future reader of the git history. Hard rules for EVERY commit, including
"Planning notes: ..." ones:
- Subject = what the change does in repo-durable terms (e.g. "Route inbound mutations to the owning
  shard executor at ingress"). No "Phase X", no increment codename.
- If a stable handle is needed, use the real feature/flag name (`cassandra.tpc.inbound_shard_dispatch`).
- Check the subject for a phase/increment token BEFORE committing — this is the recurring failure point.

## Async request paths: clear request-scoped thread-locals on the ORIGIN thread (2026-07-13)
Flipping the CQL Dispatcher to async, I moved the per-request teardown (ClientWarn/coordinator-
warnings reset, Tracing.stopSession) onto the completion thread — and forgot the origin. A pooled
Native-Transport worker sets request-scoped thread-locals (captureWarnings, CoordinatorWarnings.init,
and `Tracing.newSession` sets TraceState) before dispatching. In the sync path the same worker also
ran the `finally` teardown, so it stayed clean. Once teardown moves to the completing thread, the
worker keeps the stale state and carries it into its NEXT request → `Tracing.newSession`'s
`assert get() == null` fires under `-ea`. Rules:
- When teardown of an origin-thread thread-local moves to another thread, the origin must STILL clear
  its own copy (capture the bundle, then `ExecutorLocals.clear()` + `captureAndClear()` the origin).
  Capture ≠ clear.
- `ClientWarn.set`/`captureWarnings` preserve the current `traceState` (they only swap the clientWarn
  slot), so a stale TraceState is NOT overwritten by the next request's setup — it must be cleared.
- This class of leak is invisible to code review and unit tests; it only shows up when the LIVE traced
  path runs repeatedly. A dtest that fires several traced requests through the real native protocol
  (not `coordinator().execute()`, which bypasses the Dispatcher) is what caught it. Always exercise a
  newly-activated dormant path end-to-end before trusting it.

## macOS: single-node in-JVM native dtests run; multi-node needs loopback aliases (2026-07-13)
A 1-node `distributed.Cluster` dtest with `NATIVE_PROTOCOL` + the datastax driver runs on macOS
(only binds 127.0.0.1). A 3-node one fails `failed to bind to /127.0.0.2:7012` — macOS doesn't bind
127.0.0.2+ by default. Bind with `sudo ifconfig lo0 alias 127.0.0.2 up` (etc.) or defer multi-node
to Linux/CI. Not a code failure. Complements [[feedback_macos_multinode_dtest_unreproducible]]
(CCM/TCM) and [[feedback_injvm_dtest_runs_on_macos]].

## Allocation-free ≠ cheaper CPU: TreeSet(CASE_INSENSITIVE_ORDER) is not a free swap (2026-07-13)
To kill a per-write `toLowerCaseLocalized` allocation in the system-keyspace checks, the first cut
made the name sets `TreeSet(String.CASE_INSENSITIVE_ORDER)` — allocation-free `contains`. Profiling
on the rig showed it was a REGRESSION: the keyspace-check CPU went 4.01% → 5.99%. The comparator does
`Character.toUpperCase`/`toLowerCase` per char, and `TreeSet.contains` does ~log(n) compares per
lookup, ×~8 lookups per `getKeyspaceInstance` — more CPU than the allocate-lowercased-copy + hash it
replaced. The allocation was gone (good for the GC tail) but on-CPU got worse.
- Rule: removing an allocation can COST CPU if the replacement does per-char/per-compare work. For
  allocation-free case-insensitive membership on a hot path, prefer a direct hash `contains(name)`
  fast-path and only lowercase-a-copy when the input actually contains an uppercase char (rare) —
  not a comparator that case-folds every char of every compare.
- Rule: a "cheap, obvious" micro-opt still needs the re-profile. This one looked like free
  low-hanging fruit and was net-negative on CPU until measured. The frame-level self-cost fold caught
  it where aggregate busy% (±1pp noise) could not. Reinforces [[feedback_cassandra_jar_rebuild]] /
  [[feedback_verify_metrics_at_source]]: prove the win at the frame level, per-arm, before claiming it.

## A new dropwizard metric `type` must be registered in metricGroups, or `<clinit>` kills every request (2026-07-13)
CQL ingress routing built fine, unit-tested green, but the first native request on the rig died: a fresh
metric group `CqlShardRouting` (via `new DefaultNameFactory("CqlShardRouting")`) is not in
`CassandraMetricsRegistry.metricGroups` (a hand-maintained `ImmutableSet` of every allowed metric `type`),
so `Metrics.counter(...)` → `verifyUnknownMetric` throws `IllegalStateException: Unknown metric group`.
That throw is inside the class's static initializer, so it becomes `ExceptionInInitializerError` then
`NoClassDefFoundError: Could not initialize class …` on EVERY subsequent access — the node stays up but
serves nothing while the feature is enabled. Invisible to unit + in-JVM dtests (they never register the
group under a live registry the way the running node does).
- Rule: adding metrics under a brand-new `type` string requires ALSO adding it to
  `CassandraMetricsRegistry.metricGroups` (the class comment says so) — or the build fails at runtime, not
  compile. Prefer reusing an existing registered group: the internode sibling `ShardInboundRouter` puts its
  counters under `MessagingMetrics.TYPE_NAME` ("Messaging"); the CQL/native analogue is
  `ClientMetrics.TYPE_NAME` ("Client"). Name the counters distinctively (`CqlIngressRouted`) to avoid
  collision within the shared group. Reuse is the smaller change (no core-registry / virtual-table churn).
- Rule: a metric registration that runs lazily on first request (static field on a route class loaded from
  `dispatch()`) is a live-path landmine a green unit suite hides. Exercise the real native transport
  (drive one prepared write through a socket, watch the node's log for `<clinit>`/`NoClassDefFoundError`)
  before trusting a newly-flagged path — the same "dormant path end-to-end" rule as the async teardown leak.

## Check the documented runbook before declaring an operational blocker (2026-07-13)
- Mistake: hit "loadgen deleted, must provision" and reported it as a BLOCKER needing the user, after
  `hcloud context list` showed no active context → I concluded "hcloud unauthed." User corrected:
  "Why is hcloud not auth'd. Instructions should be in runbook."
- Reality: the project CLAUDE.md (`tasks/tpc/planning/CLAUDE.md`) points at
  `~/repos/agent-common/CLAUDE.md`, whose `rig/cloud.md` documents the whole flow: token at
  `~/repos/agent-common/.secrets/hcloud.token`, used via `export HCLOUD_TOKEN=$(cat …)`. `hcloud` reads
  the env var — an empty `context list` is EXPECTED (env-var auth, not a persisted CLI context), not
  "unauthed." Provisioning a fresh ccx43 loadgen is routine and scripted there.
- Rule: before surfacing any access/auth/provisioning/tooling gap as a blocker or an
  AskUserQuestion, READ the operational runbooks the project CLAUDE.md links (here: agent-common/rig/*.md,
  gotchas.md). "The tool looks unauthed / the box is gone" is usually a documented, self-serviceable
  step, not a user decision. Reserve the user's attention for genuine choices.
- Rule: don't infer "unauthed" from one auth surface (`context list`) — check how the token is actually
  supplied (env var, config file, secret path) per the runbook.

## Characterize the box's true throughput ceiling BEFORE picking an A/B operating point (2026-07-16)
- Mistake: ran a 3-round read A/B at "offered 140k" believing it was the loaded knee. It delivered only
  ~99k with cass at ~50% CPU. User challenged the setup ("why 6-core boxes, is the loadgen the bottleneck,
  same spec?"). A concurrency+rate sweep then showed the box's real max is ~265k r/s and the loadgen was
  idle (~4/16 cores) — so my "loaded" A/B had run at ~37% of capacity. The operating point was wrong.
- Rule: before any latency A/B, PIN the box ceiling first: sweep offered-rate AND concurrency, measure
  BOTH cass cores (pidstat) and loadgen cores, find where delivered plateaus. Pick the A/B rate relative
  to the MEASURED delivered ceiling, not the offered `--rate` (easy-cass-stress delivers only ~0.65–0.71×
  of `--rate`; offered ≠ delivered). Run the A/B across the full range (light / near-knee / overload), not
  one point — a single mistaken point misleads.
- Rule: identical `delivered` at very different cass CPU (e.g. 99k @ 34% vs 99k @ 54%) proves the ceiling
  is closed-loop concurrency/latency, NOT cass compute. That test instantly answers "what's the bottleneck."
- Rule (HT boxes): mpstat "busy%" under-reports physical saturation. On 6C/12T, ~66% mpstat at the
  throughput plateau = all 6 physical cores maxed (the idle HT siblings can't add throughput). "90–100%
  mpstat under CPU-bound load" is unreachable by construction; don't chase it — measure cores via pidstat.
- Rule: easy-cass-stress STDOUT p99 is a windowed/junk value (saw ON 4.46 vs OFF 1.34 that inverted under
  the real distribution). Trust ONLY the `--hdr` `-reads.txt` HdrHistogram file for percentiles. And the
  HDR excludes timed-out reads, so under overload read the client ERROR count alongside it.
- Rule: to launch a loadgen run over ssh that outlives the session, BACKGROUND THE SSH ITSELF on the rig
  (`$SSHLG "cass-stress … --duration Ns > log 2>&1" &`); never `setsid bash -c '…nested $VAR…'` — the
  nested quoting garbled `$RATE`→empty and reproduced a fake "delivered=0" anomaly.

## Don't ship an unverified mechanism as half a diagnosis (2026-09-15)

While explaining the CASSANDRA-21671 read-ahead leak I gave two mechanisms: map-entry
accumulation (verified) and 256 KiB buffer stranding via an allocate-thread != close-thread
mismatch (not verified, flagged as such). The user asked for the case. There isn't one: every
scan-reader site creates and closes inside one task on one thread, and `clear(true)` frees
"whatever block is in my map for this path", so even out-of-order closes on one thread balance.

**Rule:** before naming a failure mechanism at all - even hedged - grep the call sites and
establish reachability. A hedge does not make an unreachable mechanism worth stating; it just
makes the reader do the work. State only what I can trace, and say plainly what I did not check.

## Verify config defaults before reasoning from them (2026-09-16)

I asserted "the chunk cache is enabled (default)" when reasoning about which code path is live.
`file_cache_enabled` defaults to **false** in 5.0 (`conf/cassandra.yaml`,
`CassandraRelevantProperties.FILE_CACHE_ENABLED` has no default -> `getBoolean()` returns false),
so the chunk cache is OFF by default and the compressed read-ahead path is the default path.

**Rule:** a claim of the form "X is the default" is a code lookup, not a recollection.

## Trace a degradation to its startup check before calling it graceful (2026-09-19)

Adding the Linux-only `sync_file_range` symbol to `NativeLibraryLinux` would have broken
`Native.register` for that whole class on AIX/FreeBSD/Solaris, which also use it. I reported that
as "it degrades, it does not crash", reasoning from the `try*` wrappers that swallow
`UnsatisfiedLinkError`. Wrong: `StartupChecks.checkNativeLibraryInitialization` is in
`DEFAULT_TESTS` and throws when `!NativeLibrary.isAvailable()`, so those platforms would have
failed to boot. I had to correct it in the next message, and it changed the user's decision.

**Rule:** when characterising how a subsystem degrades, follow the "unavailable" flag to every
reader before describing the blast radius — a startup check turns a silent degradation into a node
that will not start. Grep the availability accessor, do not reason from the call sites you
happen to have open.

## The plan's location for a fix may not cover the default code path (2026-09-19)

The agreed plan put the post-truncate reset of the writeback positions in
`SequentialWriter.truncate(long)`. `CompressedSequentialWriter` has its own private
`truncate(long, long)` that calls `fchannel.truncate` directly and never routes through it — and
compressed is the default for SSTable data, so the fix would have missed the path that matters.

**Rule:** before implementing a plan item that says "hook method X", grep for every caller and
every subclass that reimplements X. An agreed plan is a decision about intent, not a verified
claim about the call graph.

## A read-back cannot see which sync you issued (2026-09-19)

For CASSANDRA-21679 I changed four writers' close paths from `fdatasync` to full `fsync` and leaned
on the existing real-file transactional tests. Those tests assert the file's *bytes* at prepare and
commit, which cannot distinguish `fsync` from `fdatasync` — so all four close paths could have been
wrong and every test would still have been green. One of them was.

**Rule:** when a change alters *which* call is made rather than what ends up on disk, file-level
assertions are not coverage. Find the single funnel the calls pass through and assert on it — and
check first whether the suite neuters the real boundary (`cassandra.skip_sync=true` makes
`SyncUtil.force` never reach `FileChannel.force`, so a channel-level spy would pass vacuously).

## Prove a new test can fail before trusting it (2026-09-19)

I wrote a sync-contract test that passed first time across four writers. Passing first time is not
evidence. Reverting each of the four close paths one at a time showed each mutation killed exactly
the matching case, and reverting `syncDataOnlyInternal` to a full fsync killed all four.

**Rule:** for any test written to lock in a behaviour that just changed, mutate the behaviour back
and confirm the test fails. Restore the source with `cp`, never `mv` — `mv` keeps the backup's mtime,
ant then skips the recompile, and the stale mutated class reads exactly like a flaky test.

- After changing a method signature, clean build/test/classes and run `ant check` before pushing: incremental javac skips dependents, so a non-compiling override passed locally (2026-10-25).

## Never `git checkout -- <path>` in a repo holding someone's uncommitted patch (2026-11-08)
- Mistake: to drop one experimental edit in `~/repos/cassandra-easy-stress`, ran `git checkout -- src`, which also
  wiped the uncommitted `--no-ramp` patch on the same file. Had to re-apply from memory.
- Rule: revert a single experimental change by reversing that edit (or `git stash` the good state / commit to a
  local WIP branch first). Before any path-wide checkout/restore, `git diff --stat` and confirm everything listed
  is meant to go.

## Don't edit a shell script while it is running (2026-11-08)
- Mistake: patched `sweep.sh` (python rewrite in place) while a background sweep was executing it. Bash reads
  scripts incrementally, so the running sweep picked up half-new logic mid-run.
- Rule: copy the script to a run-specific file before launching (`cp sweep.sh /tmp/run.sh && bash /tmp/run.sh`),
  or wait for the run to finish before editing.

## Every harness step must fail loudly when the load didn't run (2026-11-08)
- Mistake: a stale parquet FILE made `mkdir -p <dir> && stress …` skip the stress run at every step; the sweep
  printed delivered=0 and stale error counts from old logs and exited 0.
- Rule: each step deletes its own previous outputs first and asserts delivered ≥ ~50% of offered, aborting
  otherwise. Silence or zeros are not results.

## Validate the measurement before the measured (2026-11-08)
- Four harness defects surfaced in one baseline (stress ramp 0.27×, client warm-up p99, `perf -p` +25% CPU,
  stale-output skip). Each looked like a Cassandra property at first glance.
- Rule: for any new rig/harness, before the first real sweep: (1) client count == server count, (2) per-second
  latency series shows no start-up artifact, (3) CPU with vs without each observer (perf, profilers) is within
  noise, (4) a deliberately failed step aborts.

## A teardown check must prove success, not infer it from silence (2026-11-08)
- Mistake: auto-teardown ran `hcloud server delete …; echo "servers left: $(hcloud server list | wc -l)"`. The Mac
  had lost DNS: every call failed, `wc -l` of empty output printed 0, and two servers kept billing until the next
  manual check.
- Rule: teardown retries each delete until it succeeds, then requires a list call that EXITS 0 and shows no
  servers; on any API error it keeps retrying (or alerts), never reports done. Same for any "nothing left" check:
  an error is not an empty result.

## Treat measured topology as data that can be noisy (2026-11-08)
- A c2c run returned overlapping "groups" (6-21 and 6-18) because one vCPU's row had outliers. Using it would
  have pinned shards to a nonsense layout.
- Rule: groups from blocks.py must be disjoint and cover every vCPU; otherwise re-run c2c. Run it twice on every
  new instance and require identical groups.

## Don't name shell variables after bash specials (2026-11-08)
- `GROUPS=$3` silently did nothing (bash reserves GROUPS) and cut the rest of the line, leaving ORDER unset; the
  A/B exited at once. Also `declare -A` fails on macOS bash 3.2.
- Rule: prefix script variables (CPU_GROUPS), and run `bash -n` plus a dry first step before a long launch.

## Ingress-routing experiments must match the workload's real CL/RF (2026-11-08)
- The stress tool's default keyspace is RF=3; RF=1-only read routing would have routed nothing and looked like
  "no effect". Caught by reading the stress defaults before launch, then proven by per-step routing counters.
- Rule: every arm logs the counters of the path it claims to exercise, and the run aborts or flags when they
  don't move.

## Check where files already resolve before moving them (2026-11-15)
- Asked to "move the agent notes into agent-common", I created a new `cassandra/direct-io/` dir. The notes were
  already in `agent-common/tasks/cassandra/` through the fork's `tasks/` symlink; the user meant that tree.
- Rule: `ls -la` the source path first. If it already resolves under the destination, say so and confirm the
  intended spot instead of inventing a new location. Task notes go in flat `tasks/cassandra/<task-name>/`.

## Chain cloud runs on the box, not from the laptop
- A local `until ssh ...` waiter dies when the laptop sleeps. A box waiting on it to start the next step bills for nothing; this cost ~9 h idle on 2026-11-15.
- Chain sequential matrices in one detached script on the box: `matrix A; matrix B; collect`.
- Add a box-side failsafe so an idle box can't bill forever, e.g. `shutdown -h +N` after the last step. Note that a stopped Hetzner server still bills until it is deleted.

## Dry-run a watcher's done-detection before launching
A watcher grepped two logs in one call and took `tail -1`; the second file's lines always came last, so it never
saw the first file's DONE line and the box idled ~30 min. Before an unattended run, feed the poll command a fake
finished log and confirm it exits. Check each verdict line on its own, never via the tail of a merged grep.

## Hetzner ubuntu-24.04 image: 1.4 GB root fs since Nov 2026
The image now ships a 1.4 GB filesystem in its 4.5 GiB root partition. With `resize_rootfs: false`,
cloud-init's apt update filled it and READY never appeared, so the launcher waited out its deadline.
Keep `growpart: off` but set `resize_rootfs: true`; launchers must fail fast on `cloud-init status: error`.

## 2026-11-29 — core-scaling harness dry runs (tpc/core-scaling/)
- **Watchdogs must be cancelled on exit.** A run's "sleep N; teardown" timer outlived it and deleted the NEXT run's
  servers (teardown matches rig names). Record the watchdog pid, kill it in every exit path; refuse concurrent runs.
- **easy-cass-stress `--parquet`/`--csv` drop events** (4096-slot queue, one writer thread): 13–15% lost at modest
  rates → biased latency. Use `--hdr-log` (lossless per-second HdrHistogram intervals, fork commit 44773f3).
- **Overload throughput ≠ capacity.** Deep client queues let Cassandra batch harder: 1 vCPU did 74k/s overloaded vs
  ~30k at p99 ≤ 10 ms. Search capacity on offered rate against the latency bound; rank configs the same way.
- **Live JMX resize ≠ startup config** for native_transport_max_threads (−20% capacity live). Test equivalence first.
- **Stage executors are lazy:** ReadStage/MutationStage MBeans appear only after first use — verify their config
  after traffic, not right after start. Cassandra rejects concurrent_reads/writes < 2.
- **The branch's async write path doesn't record ClientRequest Write latency/timeouts/failures.** Count writes at
  the table (Table WriteLatency Count) for any cross-tree comparison.
- **A fixed fill rate can exceed a throttled config's write capacity** → silent key loss; re-write until complete.
- `pkill -f X` over ssh kills its own shell (cmdline contains X): use `pkill -f '[X]...'`.

## 2026-11-30 — flaky uplink vs large uploads
- On a mobile/flaky uplink SSH uploads > ~1 MB die with "message authentication code incorrect" (corruption in
  transit); downloads are fine. Don't push big artifacts from the Mac: build them on the cloud side from a pushed
  commit (also better provenance). Test with `head -c 4M /dev/urandom | ssh host wc -c` before blaming the rig.
- Every measured step after a JVM restart needs the warm-up, not just the capacity search: a cold JVM offered the
  warm capacity builds a backlog it never clears (default config read 341k vs 420k warm, p99 13 s).
- `ssh host bash -s < script` where the script itself runs ssh: the inner ssh reads the rest of the script from
  stdin and it never runs. Use `ssh -n` inside, or copy the script and run the file.
- Before freezing a scaling design, measure every knob the design co-varies with the scaled variable (here:
  connections scaled with cores) at fixed load. Compare client p99 with server p99 on the first top-point step;
  a large gap means the bottleneck is outside the system under test.

## Don't file a measurement gap as "noise" before attributing it (2026-12-02)

I wrote the core-scaling capacity repeat gap (354k vs 415k, same config) up as rig repeatability. The user
challenged it; the ledger already held the attribution: steal 0%, a flat p99-vs-rate curve near the 10 ms bound
(±2.5 ms step noise → ±30k capacity), a single-pass search capped by one rung at 10.2 ms, and a warm-up that
overloaded a cold JVM. All within our control.

**Rule:** "variance" is a conclusion, not an observation. Before calling a spread noise, tabulate every step at that
config (rate, p99, server p99, GC, queue, steal, order) and name what differs; call it noise only when nothing does.

## Cassandra JMX timers are decaying reservoirs, not per-step measurements (2026-12-02)

`Client/Queued` p99/mean read per step carried samples from minutes earlier (mean 337 ms during a 48k/s step after a
fill; 4.7 ms at 290k while Little's law on the NTR pending count gave 0.2 ms). **Rule:** per-step numbers come from
counters (Count deltas, pending/active gauges + Little's law) or from client histograms; a Timer's percentile or
mean is only a sanity check, never a step result.

## Same cloud instance type can be a different host; and diagnostics can be the perturbation (2026-12-02)

cl3's ccx43 drew a different EPYC-Milan host (BogoMIPS 4792.8, `erms fsrm`) than every earlier run (4393.8):
+17% CPU per read, so the pre-registered 220k point was saturated and the baseline gate stopped the run. The same run
showed `ss -tin` (per-socket TCP info) causing a 63 ms p99 second. **Rules:** compare host fingerprints (BogoMIPS,
CPU flags) before trusting a cross-run comparison; any diagnostic that walks every socket or thread runs outside the
measured window, and a new instrument's first run is checked second-by-second against the step's timeline.

## A guard must tell "no reading" from "wrong reading" (2026-12-02, q1)
The host guard treated an empty BogoMIPS (node unreachable) as a host mismatch and paid for two more ccx63 nodes.
Cause: the orchestrator's ssh key from the previous run was left registered and reused. Rule: every check that
spends money on a retry must stop on a missing measurement; teardown deletes every resource it created, keys included.

## Check a hardware explanation against the workload's own counters (2026-12-02, q1)
I blamed a "3× slower" cpuset on a microbenchmark number; Cassandra's CPU per read on it matched the previous node.
The user asked whether it was really the platform. Rule: before attributing a result to hardware, show the workload
itself paying for it (CPU per op, instructions per op) — a calibration kernel is a hint, not evidence.

## Stop rules must use the units the design actually controls (2026-12-02, q2)
The baseline range was absolute reads/s for 8 vCPU, but core points come from per-instance L3 layouts (6 vCPU on
q2). Rule: any threshold on a quantity that scales with a free design variable is written per unit of it (per vCPU).

## A capacity rule must be checked against real per-run scatter before it gates a paid run (2026-12-03)
Rev 4's "cliff" capacity was in practice a 50 ms p99 cap on one 60 s window; q4 showed that p99 scatters 2–6× at one
rate, wider than the 3% search step, so the pilot stop fired on rule noise. Each relaunch fixed the previous stop and
met a new one; the user stopped the work at ≈ €71. Rule: before any paid launch, replay every stop rule and the
capacity definition against real per-run data from earlier runs (not a model with assumed noise), and say up front
how many launches the budget allows before stopping to rethink.
