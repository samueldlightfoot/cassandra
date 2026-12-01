
## 2026-12-01 — core-scaling full run (three harness bugs, each found only at full scale)
- Killing a `bash -c "...; sleep N; teardown"` watchdog: never kill the sleep first — bash runs the teardown next.
  Kill the process group atomically (`kill -9 -- -<pgid>`). Test any kill path with a dummy before using it on a
  live rig.
- Per-step output files keyed by a counter that resets per phase collide across phases; a step must delete its
  own tag's files first, and tags must be unique per run.
- Loadgen NICs (Hetzner virtio, 1 rx queue) need RPS too, not just the server: one softirq core tripped the
  loadgen-busy gate at ~70% regardless of load. Small dry boxes (1 loadgen, low rates) hid all three.
- A run that is stopped by hand must be stopped with SIGKILL to master (no trap) and resumed via SEED — and the
  first thing to check after any manual intervention is that every server still exists.
