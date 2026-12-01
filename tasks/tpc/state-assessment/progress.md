# Progress — TPC state assessment

- 2026-11-29: Fable review done (subagent could not write files; main session saved findings.md). Spot-checked:
  Dispatcher.processRequest always calls processRequestAsync and non-LWT writes always use
  mutateWithTriggersAsync (write path not flag-gated) — confirmed; pq_stats.py bins by scheduled start so `rate`
  ≈ offered under backlog — confirmed.
