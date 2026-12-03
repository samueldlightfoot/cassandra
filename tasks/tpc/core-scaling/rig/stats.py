"""Raw artefacts of one measured step -> one summary dict with its validity gates.

Used by drive.py (capacity search and gates during the run) and by the report scripts (every published number is
recomputed from the same raw files). Definitions follow core-scaling/task_plan.md (pre-registered 2026-11-29).
"""
import glob, json, math, os, re, statistics

P99_BOUND_MS = 10.0
CLIFF_P99_CAP_MS = 50.0       # rev 4: capacity is the throughput cliff; p99 only a sanity cap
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


# ---- where the client-side time goes (client-latency-gap) ------------------------------------------------------------

def ss_summary(paths):
    """Per-second rows "ts sockets sum_recvq max_recvq sum_sendq max_sendq" from one or more hosts -> mean of the
    summed queues (bytes, all hosts together) and the largest single-socket queue seen."""
    tot_r = tot_s = 0.0; mr = ms = 0; found = False
    for p in paths:
        rows = [list(map(float, l.split())) for l in open(p) if len(l.split()) == 6]
        if not rows: continue
        found = True
        tot_r += statistics.mean(r[2] for r in rows); tot_s += statistics.mean(r[4] for r in rows)
        mr = max(mr, max(r[3] for r in rows)); ms = max(ms, max(r[5] for r in rows))
    if not found: return {}
    return {"recvq_mean": tot_r, "recvq_max": mr, "sendq_mean": tot_s, "sendq_max": ms}


def thread_snap(path):
    lines = open(path).read().splitlines()
    ts = int(lines[0].split()[1])
    d = {}
    for l in lines[1:]:
        f = l.split()
        if len(f) == 4: d[f[0]] = (f[1], int(f[2]) + int(f[3]))
    return ts, d


def hottest_threads(t0, t1, n=5):
    """[(comm, % of one CPU)] for the busiest threads of one process between two snapshots."""
    (a_ts, a), (b_ts, b) = thread_snap(t0), thread_snap(t1)
    dt = max((b_ts - a_ts) / 1000, 1e-3)
    busy = [(comm, (t - a.get(tid, (comm, 0))[1]) / dt) for tid, (comm, t) in b.items()]   # ticks/s = % of a CPU; new threads count from 0
    return sorted(busy, key=lambda x: -x[1])[:n]


SP_NEW = re.compile(r"^\[([\d.]+)s\].*Safepoint .*Total: (\d+) ns")
SP_OLD = re.compile(r"^\[([\d.]+)s\].*Total time for which application threads were stopped: ([\d.]+) seconds")


def stw(path, t0, t1):
    """Stop-the-world time inside [t0, t1] s of JVM uptime: (fraction of the window, longest pause in ms)."""
    tot = longest = 0.0
    for l in open(path, errors="replace"):
        m = SP_NEW.match(l)
        sec = int(m.group(2)) / 1e9 if m else None
        if not m:
            m = SP_OLD.match(l)
            sec = float(m.group(2)) if m else None
        if m and t0 <= float(m.group(1)) <= t1:
            tot += sec; longest = max(longest, sec)
    return tot / max(t1 - t0, 1e-3), longest * 1000


def client_internals(step_dir, settle, dur):
    out = {}
    ss = ss_summary(glob.glob(f"{step_dir}/lg*/*.ss"))
    out.update({f"lg_{k}": v for k, v in ss.items()})
    hot = []
    for t0 in glob.glob(f"{step_dir}/lg*/*_[0-9]*.t0"):
        t1 = t0[:-1] + "1"
        if os.path.exists(t1):
            top = hottest_threads(t0, t1)
            if top: hot.append((top[0][1], top[0][0], top))
    if hot:
        pct, name, top = max(hot)
        out.update(lg_hot_thread_pct=pct, lg_hot_thread=name, lg_hot_threads=[(c, round(p)) for c, p in top])
    st = [stw(p, settle, dur) for p in glob.glob(f"{step_dir}/lg*/*_[0-9]*.gc")]
    if st:
        out.update(lg_stw_frac_max=max(f for f, _ in st), lg_stw_longest_ms=max(m for _, m in st))
    return out


# ---- scheduler and TCP counters (client-latency-gap cl3) -----------------------------------------------------------

def sched_families(start, end, window_s):
    """Per thread family: run-queue wait per timeslice (us) and total run-queue wait (CPU-equivalents)."""
    def load(p):
        d = {}
        for l in open(p):
            f = l.split()
            if len(f) == 5: d[f[0]] = (f[1], int(f[3]), int(f[4]))
        return d
    a, b = load(start), load(end)
    fam = {}
    for tid, (comm, w, n) in b.items():
        w0, n0 = a.get(tid, (comm, 0, 0))[1:]
        x = fam.setdefault(re.sub(r"[-:_#]?\d+$", "", comm), [0, 0])
        x[0] += w - w0; x[1] += n - n0
    return {k: {"wait_us_per_slice": v[0] / v[1] / 1000 if v[1] else 0.0, "wait_cores": v[0] / 1e9 / window_s}
            for k, v in fam.items() if v[1] > 0}


NSTAT_KEYS = ("TcpInSegs", "TcpOutSegs", "TcpExtDelayedACKs", "TcpExtDelayedACKLocked", "TcpExtTCPAutoCorking",
              "TcpExtTCPPureAcks", "TcpExtTCPHPAcks", "TcpRetransSegs", "TcpExtTCPBacklogCoalesce")


def nstat_delta(a, b):
    def load(p):
        d = {}
        for l in open(p):
            f = l.split()
            if len(f) >= 2 and f[1].isdigit(): d[f[0]] = int(f[1])
        return d
    x, y = load(a), load(b)
    return {k: y.get(k, 0) - x.get(k, 0) for k in NSTAT_KEYS}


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
    started = len(glob.glob(f"{step_dir}/lg*/*_[0-9]*.log"))
    if started > len(js): inv.append(f"{started - len(js)} of {started} stress processes have no result")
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
    s.update(client_internals(step_dir, meta[0]["settle"], meta[0]["dur"]))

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
    if "queued_n" in w[-1]:   # NTR queue time (decode -> start); outside the coordinator latency timer
        s["queued_p99_ms"] = w[-1]["queued_p99_us"] / 1000
        s["queued_mean_ms"] = w[-1]["queued_mean_us"] / 1000
    nss = ss_summary([f"{step_dir}/node/ss.txt"]) if os.path.exists(f"{step_dir}/node/ss.txt") else {}
    s.update({f"node_{k}": v for k, v in nss.items()})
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
    if os.path.exists(f"{step_dir}/node/start.sched"):
        tw = (int(open(f"{step_dir}/node/end.ts").read()) - int(open(f"{step_dir}/node/start.ts").read())) / 1000
        s["sched"] = sched_families(f"{step_dir}/node/start.sched", f"{step_dir}/node/end.sched", max(tw, 1))
    if os.path.exists(f"{step_dir}/node/start.nstat"):
        tw = (int(open(f"{step_dir}/node/end.ts").read()) - int(open(f"{step_dir}/node/start.ts").read())) / 1000
        d = nstat_delta(f"{step_dir}/node/start.nstat", f"{step_dir}/node/end.nstat")
        s["node_tcp_per_op"] = {k: v / (s["completed"] * tw) for k, v in d.items()} if s["completed"] else {}
    lg_n = [(p, p[:-1] + "1") for p in glob.glob(f"{step_dir}/lg*/*.nstat0") if os.path.exists(p[:-1] + "1")]
    if lg_n:
        tot = {}
        for a, b in lg_n:
            for k, v in nstat_delta(a, b).items(): tot[k] = tot.get(k, 0) + v
        lw = meta[0]["dur"] - meta[0]["settle"] - 3
        s["lg_tcp_per_op"] = {k: v / (s["completed"] * lw) for k, v in tot.items()} if s["completed"] else {}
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
    s["cliff_ok"] = (s["failures"] == 0 and s["completed"] >= 0.99 * offered and s["p99"] <= CLIFF_P99_CAP_MS)
    s["invalid"] = inv
    return s
