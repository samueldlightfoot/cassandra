# Findings — Inline reads at RF=3

(none yet)

## C1 round 1 only (2026-11-10) — PROVISIONAL, not a decision input
Rig: 3 × ccx23 (Cassandra 3 vCPU each, IRQ on the 4th), RF=3, LOCAL_ONE, token-aware client, ccx53 loadgen (3 procs,
RPS on), CPU = node-timed JVM ticks ÷ client-completed rate. Knee (off) ≈ 250k. One round per arm (off-r1, inline-r1);
the chain then aborted (stress produced 0 reads; logs lost with the loadgen).

| | 125k | 200k | 240k | 300k (capacity) |
|---|---|---|---|---|
| CPU µs/read off → inline | 60.3 → 54.9 (−9%) | 40.6 → 33.5 (−17%) | 34.9 → 29.7 (−15%) | 29.4 → 26.0 (−12%) |
| p99 ms off → inline | 2.25 → 1.93 | 4.56 → 3.74 | 9.75 → 4.35 (−55%) | 11.8 → 4.9 (−59%) |
| p999 ms off → inline | 4.1 → 3.9 | 7.5 → 5.8 | 15.7 → 6.7 | 32.8 → 7.3 |
| thread switches/read | 1.97 → 1.36 | 0.96 → 0.41 | 0.69 → 0.31 | 0.47 → 0.23 |
| cluster cores (of 9) | 7.53 → 6.86 | 8.13 → 6.70 | 8.46 → 7.20 | 8.85 → 7.81 |

- Same direction and size as the single-node result (p6b: CPU −16…−29%, p99 −36…−49%): the win appears to survive
  RF=3 cluster conditions. Inline fired on every read in the smoke test; per-step counters were logged.
- **Caveat that blocks a verdict:** the RF=3 fill at LOCAL_ONE left replicas incomplete (275k–450k of 500k partitions per
  node — replica writes dropped under fill overload), so some reads were cheap misses, in both arms with different data.
  Plus one round only. Re-run needed: fill at CL ALL (slower rate), verify 500k/node, 2 rounds, capture logs on abort.

## Verdict run (2026-11-11) — unattended, 2 rounds per arm, order off,inline,inline,off
Same rig as above; fill at CL ALL, 500,015 partitions on every node (C2: 498,087 after flush, all nodes equal).
Tripwire `CqlInlineReadNotLocal` = 0 in all 228 counter samples. Teardown verified (rig 11:54Z, orchestrator after).
Logs: `results/orch-run/{master,c1,c2,c3}.log`. Values: r1/r2.

### C1 — memtable-resident, LOCAL_ONE (knee off ≈ 250k → 80% = 200k)
| offered | CPU µs/read off → inline | p99 ms off → inline | p999 ms off → inline | switches/read off → inline |
|---|---|---|---|---|
| 125k | 60.5/60.9 → 48.6/48.4 (−20%) | 1.88/1.88 → 1.79/1.75 | 3.5/3.1 → 3.6/3.2 | 1.85 → 0.66 |
| 200k | 41.9/41.9 → 36.3/36.9 (−13%) | 3.69/4.11 → 3.45/3.36 | 5.4/7.5 → 5.9/4.9 | 0.90 → 0.33 |
| 240k | 35.6/35.8 → 32.2/32.1 (−10%) | 9.37/9.04 → 4.04/4.12 (−55%) | 16.1/15.1 → 6.5/6.8 | 0.63 → 0.23 |
| 300k | 29.8/29.8 → 28.5/28.9 (−4%) | 12.65/9.99 → 4.73/4.81 (−57%) | 27.8/18.1 → 6.8/7.7 | 0.44 → 0.15 |

**C1 holds:** inline wins CPU/read and p99 at every step ≥200k, both rounds. Rounds agree within ~2%.

### C2 — flushed to sstables (cache-warm), LOCAL_ONE
| offered | CPU µs/read off → inline | p99 ms off → inline | errors off / inline | cluster cores off → inline (of 9) |
|---|---|---|---|---|
| 125k | 69.8/69.7 → 59.6/59.7 (−15%) | 119/121 → 1.88/1.93 | 0 / 0 | 8.7 → 7.5 |
| 175k | 51.0/51.1 → 49.3/49.3 (−3%) | 15.9/6.9 → 2.53/2.76 | 0 / 0 | 8.9 → 8.7 |
| 225k | 39.7/39.7 → 39.5/39.4 (−0.5%) | 29.7/757 → 4.20/4.39 | 0 / 0 | 9.0 → 8.9 |
| 300k | 35.4/35.5* → 29.9/29.9 | 11,977/12,271 → 159/176 | 840k/863k / 0 | 9.0 → 9.0 |
\* off delivered only ~253k (timeouts); its CPU/read is cores ÷ delivered rate.

- Off is CPU-saturated from 175k (≈9 of 9 cores) and collapses at 225k–300k; inline holds p99 ≤4.4 ms to 225k and
  completes 300k with no errors. Knee: off ≈175–200k, inline ≈225–250k.
- **C2 holds by the rule as written** (inline lower on CPU/read and p99 at every step ≥80% of knee, both rounds), but
  the CPU margin at saturated steps (−0.5…−3%) is inside noise — once both arms use all 9 cores, CPU/read is just
  cores ÷ rate. The real C2 result is capacity and tail: same cores, ~25% more throughput before collapse, p99 an order
  of magnitude lower near the knee. At 125k (unsaturated), CPU/read is −15%.
- Unexplained: off p99 ~120 ms at 125k in both rounds (inline 1.9 ms). It was the first step after the flush, and off
  used 1.2 more cores than inline there. Repeatable, so not noise; suspect queueing on Stage.READ while the chunk cache
  warms. Not needed for the verdict.

### C3 — QUORUM, off only (sizing)
| offered | CPU µs/read | p99 ms | switches/read | cluster cores |
|---|---|---|---|---|
| 60k | 140.2/140.4 | 5.96/11.75 | 5.8 | 8.4 |
| 100k | 85.7/84.2 | 39.6/23.6 | 2.5 | 8.5 |
| 130k | collapses (p50 ≈5 s) | — | 1.8 | 8.6 |

- QUORUM knee ≈100–120k, vs ≈250k at LOCAL_ONE: about 2.2× the cluster CPU per read (2 replica reads + 1 internode
  round trip), and ~3× the thread switches/read at similar load.
- Payoff estimate for R1–R3 at QUORUM: at LOCAL_ONE, inline removed ~1.2 switches and ~12 µs/read at 125k. At QUORUM
  the local read's handoff is the same size; the remote replica's verb handling plus the response wake-up add about 2–3
  more switches/read that R3 could remove. That puts the plausible ceiling at roughly −10…−20% CPU/read at QUORUM, before
  serialisation and messaging, which R1–R3 don't touch. Estimate only; R1 alone is expected to be CPU-neutral.

### Decision (per pre-registered rule)
C1 AND C2 hold → **the lever generalises; proceed to R1.** The C2 CPU leg passes only on the letter of the rule.
The capacity and tail win is what makes it decisive.
