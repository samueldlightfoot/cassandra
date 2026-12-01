"""Raw artefacts of one measured step -> one summary dict with its validity gates.

Used by drive.py (capacity search and gates during the run) and by the report scripts (every published number is
recomputed from the same raw files). Definitions follow core-scaling/task_plan.md (pre-registered 2026-11-29).
"""
import glob, json, math, os, re, statistics

P99_BOUND_MS = 10.0
L = math.log(1.01)


def cpus(spec):
    out = []
    for p in str(spec).strip().split(","):
        if p:
            a, _, b = p.partition("-")
            out += range(int(a), int(b or a) + 1)
    return out


# ---- client side -------------------------------------------------------------------------------------------------

def merge_hists(paths, key="hist"):
    h = {}
    for p in paths:
        for b, c in json.load(open(p))[key]:
            h[b] = h.get(b, 0) + c
    return h


def pct(h, q):
    n = sum(h.values())
    if n == 0:
        return float("nan")
    want, run = q * n, 0
    for b in sorted(h):
        run += h[b]
        if run >= want:
            return math.exp((b + 1) * L) / 1e6  # bucket upper edge, ms
    return float("nan")


def mpstat_rows(path, skip=0):
    """Per-CPU mean busy/soft/steal over the per-second rows after `skip` seconds. LC_ALL=C 24h format."""
    per, seen = {}, {}
    for line in open(path):
        f = line.split()
        if len(f) < 12 or not re.match(r"^\d\d:\d\d:\d\d$", f[0]) or not (f[1].isdigit() or f[1] == "all"):
            continue
        cpu = f[1]
        seen[cpu] = seen.get(cpu, 0) + 1
        if seen[cpu] <= skip:
            continue
        usr, nice, sys_, iow, irq, soft, steal, guest, gnice, idle = map(float, f[2:12])
        r = per.setdefault(cpu, [0.0, 0.0, 0.0, 0])
        r[0] += 100 - idle; r[1] += soft + irq; r[2] += steal; r[3] += 1
    return {c: {"busy": v[0] / v[3], "soft": v[1] / v[3], "steal": v[2] / v[3]} for c, v in per.items() if v[3]}


# ---- server side -------------------------------------------------------------------------------------------------

def read_poll(path):
    rows = [l.rstrip("\n").split("\t") for l in open(path)]
    head = rows[0]
    out = []
    for r in rows[1:]:
        if len(r) != len(head):
            continue
        d = {}
        for k, v in zip(head, r):
            try:
                d[k] = float(v)
            except ValueError:
                d[k] = float("nan")
        out.append(d)
    return out


def window(rows, t0, t1):
    w = [r for r in rows if t0 <= r["ts_ms"] <= t1]
    return w


def delta(w, k):
    return w[-1][k] - w[0][k] if len(w) >= 2 else float("nan")


def thread_pools(start, end):
    """CPU seconds by thread-name family between two task snapshots (comm with trailing ids stripped)."""
    def load(p):
        d = {}
        for line in open(p):
            f = line.split()
            if len(f) == 4:
                d[f[0]] = (f[1], int(f[2]) + int(f[3]))
        return d
    a, b = load(start), load(end)
    fam = {}
    for tid, (comm, t) in b.items():
        base = re.sub(r"[-:_]?\d+$", "", comm)
        fam[base] = fam.get(base, 0) + t - a.get(tid, (comm, 0))[1]
    return {k: v / 100.0 for k, v in sorted(fam.items(), key=lambda kv: -kv[1]) if v > 0}


# ---- one step ----------------------------------------------------------------------------------------------------

def summarize(step_dir, poll_path, mode, offered, cpuset, hk, meas):
    """step_dir holds lg*/<tag>_<i>.json|log, lg*/<tag>.mpstat, node/{start,end}.* and node/mpstat.txt."""
    s = {"mode": mode, "offered": offered, "cpuset": cpuset, "hk": hk, "meas": meas}
    inv = []

    # client: merged latency over the measured window; window start = latest process t0 + settle
    js = sorted(glob.glob(f"{step_dir}/lg*/*_[0-9]*.json"))
    if not js:
        s["invalid"] = ["no client results"]
        return s
    meta = [json.load(open(p)) for p in js]
    h, sh = merge_hists(js), merge_hists(js, "service_hist")
    s["client_n"] = sum(h.values())
    s["client_rate"] = s["client_n"] / (meta[0]["dur"] - meta[0]["settle"])
    s["p50"], s["p99"], s["p999"] = pct(h, .5), pct(h, .99), pct(h, .999)
    s["svc_p99"] = pct(sh, .99)
    s["failures"] = sum(sum(m["failures"].values()) for m in meta)
    s["failure_reasons"] = {}
    for m in meta:
        for k, v in m["failures"].items():
            s["failure_reasons"][k] = s["failure_reasons"].get(k, 0) + v
    s["procs"] = len(js)
    t0 = max(m["t0_ms"] for m in meta) + meta[0]["settle"] * 1000
    t1 = min(m["t0_ms"] for m in meta) + meta[0]["dur"] * 1000

    lgb = []
    for mp in glob.glob(f"{step_dir}/lg*/*.mpstat"):
        rows = mpstat_rows(mp, skip=int(meta[0]["settle"]))
        per = [v for c, v in rows.items() if c != "all"]
        if per:
            lgb.append({"max_core_busy": max(v["busy"] for v in per), "steal": max(v["steal"] for v in per)})
    s["lg_max_core_busy"] = max((x["max_core_busy"] for x in lgb), default=float("nan"))
    s["lg_steal"] = max((x["steal"] for x in lgb), default=float("nan"))

    # server: completed count from ClientRequest timers over the client's measured window (node clock)
    rows = read_poll(poll_path)
    w = window(rows, t0, t1)
    if len(w) < 10:
        s["invalid"] = [f"server window has {len(w)} samples"]
        return s
    dt = (w[-1]["ts_ms"] - w[0]["ts_ms"]) / 1000
    # Writes are counted at the table (local apply; RF=1 single node = completed writes): the coordinator's
    # ClientRequest Write timer is not updated by every tree's write path. Reads use the coordinator timer.
    key = "reads" if mode == "R" else "table_writes"
    s["completed"] = delta(w, key) / dt
    s["coordinator_count_rate"] = delta(w, "reads" if mode == "R" else "writes") / dt
    per_s = [(b[key] - a[key]) / ((b["ts_ms"] - a["ts_ms"]) / 1000) for a, b in zip(w, w[1:])]
    s["cv"] = statistics.pstdev(per_s) / statistics.mean(per_s) if statistics.mean(per_s) > 0 else float("inf")
    half = len(per_s) // 2
    m1, m2 = statistics.mean(per_s[:half]), statistics.mean(per_s[half:])
    s["half_diff"] = abs(m2 - m1) / ((m1 + m2) / 2) if m1 + m2 > 0 else float("inf")
    s["jvm_cores"] = delta(w, "jvm_ticks") / 100 / dt
    s["cpu_us_per_op"] = s["jvm_cores"] * 1e6 / s["completed"] if s["completed"] > 0 else float("nan")
    s["ctxsw_per_op"] = delta(w, "ctxsw") / dt / s["completed"] if s["completed"] > 0 else float("nan")
    gc_ms = delta(w, "gc_young_ms") + delta(w, "gc_old_ms")
    s["gc_pause_frac"] = gc_ms / 1000 / dt
    s["server_p99_ms"] = w[-1]["read_p99_us" if mode == "R" else "write_p99_us"] / 1000
    for k in ("read_timeouts", "write_timeouts", "read_failures", "write_failures", "dropped_read", "dropped_mut",
              "memtable_switch", "compactions_done", "misrouted_puts"):
        s[k] = delta(w, k)
    s["live_sstables"] = w[-1]["live_sstables"]
    for k in ("ntr_max", "read_max", "mut_max", "shard_count"):
        s[k] = w[-1][k]
    s["ntr_pending_max"] = max(r["ntr_pending"] for r in w)
    n_ops = delta(w, key)   # table-level for writes: the coordinator write timer is 0 on the branch's async path
    if mode == "R":
        s["inline_frac"] = delta(w, "inline_reads") / n_ops if n_ops else float("nan")
    else:
        s["routed_frac"] = delta(w, "ingress_routed") / n_ops if n_ops else float("nan")
        c, u = delta(w, "contended_puts"), delta(w, "uncontended_puts")
        s["contended_frac"] = c / (c + u) if c + u else float("nan")

    # node OS: confinement, IRQ/RPS CPUs, steal
    mp = f"{step_dir}/node/mpstat.txt"
    if os.path.exists(mp):
        rows = mpstat_rows(mp)
        cs, hs = set(cpus(cpuset)), set(cpus(hk))
        other = [v["busy"] for c, v in rows.items() if c != "all" and int(c) not in cs | hs]
        s["node_other_cpu_busy_max"] = max(other, default=0.0)
        s["hk_busy_max"] = max((v["busy"] for c, v in rows.items() if c != "all" and int(c) in hs), default=float("nan"))
        s["hk_soft_max"] = max((v["soft"] for c, v in rows.items() if c != "all" and int(c) in hs), default=float("nan"))
        s["node_steal"] = max((v["steal"] for c, v in rows.items() if c != "all"), default=float("nan"))
        s["cpuset_busy_mean"] = statistics.mean([v["busy"] for c, v in rows.items() if c != "all" and int(c) in cs] or [float("nan")])
    if os.path.exists(f"{step_dir}/node/start.tasks"):
        tw = (int(open(f"{step_dir}/node/end.ts").read()) - int(open(f"{step_dir}/node/start.ts").read())) / 1000
        s["thread_cores"] = {k: v / max(tw, 1) for k, v in list(thread_pools(f"{step_dir}/node/start.tasks", f"{step_dir}/node/end.tasks").items())[:12]}

    # validity gates (task_plan "Validity gates"); capacity_ok is the capacity definition, not a validity gate
    if s["lg_max_core_busy"] > 70: inv.append(f"loadgen busiest core {s['lg_max_core_busy']:.0f}% > 70%")
    if s.get("hk_busy_max", 0) > 70: inv.append(f"IRQ/RPS CPU {s['hk_busy_max']:.0f}% > 70%")
    if max(s.get("node_steal", 0), s["lg_steal"]) >= 1: inv.append(f"steal {max(s.get('node_steal', 0), s['lg_steal']):.1f}% >= 1%")
    if s.get("node_other_cpu_busy_max", 0) > 10: inv.append(f"CPU outside cpuset+hk busy {s['node_other_cpu_busy_max']:.0f}%")
    if mode == "R" and (s["live_sstables"] > 0 or s["memtable_switch"] > 0 or s["compactions_done"] > 0):
        inv.append("R cell not memtable-resident (sstables/flush/compaction in window)")
    s["steady"] = s["cv"] < 0.05 and s["half_diff"] <= 0.03
    s["gc_flag"] = s["gc_pause_frac"] > 0.01
    s["capacity_ok"] = (s["failures"] == 0 and s["completed"] >= 0.99 * offered and s["p99"] <= P99_BOUND_MS)
    s["invalid"] = inv
    return s
