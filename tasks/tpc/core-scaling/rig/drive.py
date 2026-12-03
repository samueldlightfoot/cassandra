#!/usr/bin/env python3
"""Runs ON the orchestrator. Drives the core-scaling phases (core-scaling/task_plan.md, pre-registered 2026-11-29).

Usage: drive.py <run dir> <phase...>      phases: 0 A B C, or L / M / N alone (client-latency-gap)
Env:   DRY=1 (tiny rig: fixed cpusets from DRY_SETS, tiny rates), REDUCED_B=1 (set by the after-A gate)

Every step's raw artefacts land in <run dir>/<cell>/<step>/; every summary and cell result is appended to
<run dir>/ledger.jsonl. Nothing here edits data after the fact: the report recomputes from the raw files.
"""
import json, math, os, subprocess, sys, time, traceback
from concurrent.futures import ThreadPoolExecutor
import stats

RIG = os.path.dirname(os.path.abspath(__file__))
RUN = os.path.abspath(sys.argv[1]); os.makedirs(RUN, exist_ok=True)
DRY = os.environ.get("DRY") == "1"
K, THREADS, CONNS_PER_VCPU = 500_000, 16, 8
SETTLE, MEAS, WARM = (5, 20, 20) if DRY else (15, 45, 60)
PROC_CAP = {"R": 200_000, "W": 100_000}      # offered per stress process before adding another
SSH = ["ssh", "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null", "-o", "LogLevel=ERROR",
       "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15"]


def log(msg):
    line = f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {msg}"
    print(line, flush=True)
    open(f"{RUN}/drive.log", "a").write(line + "\n")


def record(kind, **kw):
    kw.update(kind=kind, at=time.time())
    open(f"{RUN}/ledger.jsonl", "a").write(json.dumps(kw, default=str) + "\n")


HOSTS = {}
def load_hosts():
    HOSTS.clear()
    for l in open(f"{RIG}/hosts.txt"):
        f = l.split()
        if len(f) >= 3:
            HOSTS[f[0]] = (f[1].split("=")[1], f[2].split("=")[1])
load_hosts()
def pub(n): return HOSTS[n][0]
def priv(n): return HOSTS[n][1]
def lgs(): return sorted((n for n in HOSTS if n.startswith("tpc-lg")), key=lambda n: int(n[6:]))


def sh(host, cmd, timeout=900, check=True):
    for attempt in range(4):
        r = subprocess.run(SSH + [f"root@{pub(host)}", cmd], capture_output=True, text=True, timeout=timeout)
        if r.returncode != 255: break
        # 255 = ssh itself failed (dropped connection / host rebooting). Steps are idempotent per tag: retry,
        # and log uptime so a reboot is distinguishable from a network blip.
        time.sleep(10)
        up = subprocess.run(SSH + [f"root@{pub(host)}", "cat /proc/uptime"], capture_output=True, text=True, timeout=60).stdout.strip()
        log(f"ssh to {host} failed (attempt {attempt + 1}); uptime now: {up or 'unreachable'}; retrying: {cmd[:80]}")
    if check and r.returncode != 0:
        raise RuntimeError(f"{host}: rc={r.returncode}: {cmd[:120]}\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}")
    return r.stdout


def fetch(host, remote, local):
    os.makedirs(local, exist_ok=True)
    subprocess.run(["rsync", "-a", "-e", " ".join(SSH), f"root@{pub(host)}:{remote}", local + "/"],
                   capture_output=True, timeout=600)


def node(cmd, **kw): return sh("tpc-cass", cmd, **kw)


# A loadgen NIC has one rx queue; without RPS its receive softirq lands on one core, which then trips the
# loadgen-busy gate long before the stress processes are busy. Spread it over every CPU (idempotent).
LG_RPS = r"""m=$(python3 -c 'import os;h=format((1<<os.cpu_count())-1,"x");h=h.zfill((len(h)+7)//8*8);print(",".join(h[i:i+8] for i in range(0,len(h),8)))')
for q in /sys/class/net/*/queues/rx-*; do case $q in */lo/*) continue;; esac; echo $m > $q/rps_cpus; echo 32768 > $q/rps_flow_cnt; done
sysctl -qw net.core.rps_sock_flow_entries=32768; cat /sys/class/net/*/queues/rx-0/rps_cpus | tr '\n' ' '"""


def lg_rps():
    for lg in lgs():
        log(f"{lg} rps: {sh(lg, LG_RPS).strip()}")


# ---- state ---------------------------------------------------------------------------------------------------------
STATE = f"{RUN}/state.json"
def state(): return json.load(open(STATE)) if os.path.exists(STATE) else {}
def save(**kw):
    s = state(); s.update(kw); json.dump(s, open(STATE, "w"), indent=1)


def set_cpuset(spec):
    node(f"echo {spec} > /root/cpuset")
    save(cpuset=spec)


# ---- primitives ------------------------------------------------------------------------------------------------------
LAST_ARM, LIVE = [None], {}   # what recover() replays after a deep-overload step


def arm(tree, flags, **over):
    LAST_ARM[0] = (tree, flags, dict(over)); LIVE.clear()
    args = " ".join(f"{k}={v}" for k, v in over.items())
    out = node(f"/root/rig/arm.sh {tree} {flags} {args}", timeout=900)
    proof = [l for l in out.splitlines() if l.startswith(("up ", "proof ", "knobs "))]
    knobs = dict(kv.split("=") for kv in proof[-1].split()[1:])
    # Stage executors (ReadStage, MutationStage) are created on first use, so their MBeans only exist after traffic:
    # check those overrides after the fill (fill() reads them back); check the rest now.
    for k, v in over.items():
        if k not in ("cr", "cw") and knobs.get(k) != str(v):
            raise RuntimeError(f"arm {tree}/{flags}: {k}={knobs.get(k)} after start, wanted {v}")
    save(pending_over={k: v for k, v in over.items() if k in ("cr", "cw")})
    if flags == "inline" and "cql_inline_reads=true" not in out: raise RuntimeError("inline flag not on cmdline")
    if flags == "wpin" and "shard_routing=true" not in out: raise RuntimeError("routing flag not on cmdline")
    log(f"arm {tree} {flags} {args}: " + " | ".join(proof))
    save(arm_flags=flags)
    return {"tree": tree, "flags": flags, "over": over, "proof": proof, "knobs": knobs}


def knob(k, v):
    out = node(f"/root/rig/knob.sh {k} {v}").strip().splitlines()[-1]
    knobs = dict(kv.split("=") for kv in out.split()[1:])
    if knobs.get(k) != str(v):
        raise RuntimeError(f"knob {k}: read back {knobs.get(k)}, wanted {v}")
    log(f"knob {k}={v}: {out}")
    LIVE[k] = v
    return knobs


def overloaded(s):
    return (s.get("gc_pause_frac") or 0) > 0.05 or (s.get("completed") or 0) < 0.9 * s.get("offered", 0)


def recover(cell, mode, rate, cpv, n):
    """Deep overload leaves millions of queued requests and a churned heap, which fail the next step whatever its
    rate. Restart on the same arm, refill, re-apply live knobs and warm up, so the next step starts clean."""
    tree, flags, over = LAST_ARM[0]; live = dict(LIVE)
    log(f"{cell}: deep overload, restarting before the next step")
    arm(tree, flags, **over); fill(mode)
    for k, v in live.items(): knob(k, v)
    step(cell, f"rewarm{n}", mode, 0.5 * rate, meas=WARM - SETTLE, conns_per_vcpu=cpv)


def fill(mode):
    """Fresh keyspace, every key written once in order (sequence), then prove the dataset state."""
    hk = node("cat /root/hk").strip()
    node(f"taskset -c {hk} /root/cassandra/bin/cqlsh {priv('tpc-cass')} -e 'DROP KEYSPACE IF EXISTS cassandra_easy_stress'", check=False)
    # A throttled grid config (e.g. 2 mutation threads) can't absorb a fixed fill rate: writes time out and keys go
    # missing. Re-write every key (same keys, so the dataset is unchanged) at half the rate until it is complete.
    rate = 20_000 if DRY else 150_000
    for p in range(3):
        sh(lgs()[0], f"cassandra-easy-stress run KeyValue --host {priv('tpc-cass')} --prometheusport 0 --no-ramp "
                     f"--threads {THREADS} -p {K // THREADS} --replication \"{{'class':'SimpleStrategy','replication_factor':1}}\" "
                     f"--readrate 0 --pg sequence --rate {rate} -d {int(1.6 * K / rate) + 5}s > /root/fill.log 2>&1", timeout=900)
        ts = node(f"CASSANDRA_CONF=/root/cassandra/conf taskset -c {hk} /root/cassandra/bin/nodetool tablestats cassandra_easy_stress.keyvalue")
        parts = int(next(l for l in ts.splitlines() if "Number of partitions" in l).split(":")[1])
        sst = int(next(l for l in ts.splitlines() if "SSTable count" in l).split(":")[1])
        log(f"fill {mode} pass {p + 1} at {rate}/s: partitions={parts} sstables={sst}")
        if parts >= 0.98 * K: break
        rate //= 2
    if parts < 0.98 * K: raise RuntimeError(f"fill holds {parts} of {K} partitions")
    if mode == "R" and sst > 0: raise RuntimeError(f"R fill flushed: {sst} sstables")
    pend = state().get("pending_over") or {}
    if pend:
        # A range read goes through ReadStage, so its executor (and MBean) exists before the read-back.
        node(f"taskset -c {hk} /root/cassandra/bin/cqlsh {priv('tpc-cass')} -e 'SELECT key FROM cassandra_easy_stress.keyvalue LIMIT 5' > /dev/null", check=False)
        out = node("/root/rig/knob.sh show").strip().splitlines()[-1]
        knobs = dict(kv.split("=") for kv in out.split()[1:])
        for k, v in pend.items():
            if knobs.get(k) != str(v):
                raise RuntimeError(f"after fill: {k}={knobs.get(k)}, wanted {v} ({out})")
        log(f"fill: startup overrides confirmed {pend}")
        save(pending_over={})


STEP_FIXED = {}   # procs/conns every step uses unless told otherwise (rev 4 holds total connections fixed)
STEP_N = [0]
PHASE = ["s"]   # step tags carry the phase, so they never repeat within a run
def step(cell, label, mode, offered, meas=MEAS, settle=SETTLE, conns_per_vcpu=CONNS_PER_VCPU, sampler=True, procs=None, conns=None, during=None):
    st = state(); cpuset, hk = st["cpuset"], st["hk"]
    L_ = lgs(); offered = int(offered)
    procs, conns = procs or STEP_FIXED.get("procs"), conns or STEP_FIXED.get("conns")
    P = procs or max(1, min(st.get("max_procs", 4), math.ceil(offered / len(L_) / PROC_CAP[mode])))
    conns = conns or max(1, round(conns_per_vcpu * len(stats.cpus(cpuset)) / (len(L_) * P)))
    each = max(1, offered // (len(L_) * P))
    STEP_N[0] += 1
    tag = f"{PHASE[0]}{STEP_N[0]:04d}"
    d = f"{RUN}/{cell}/{label}"
    if sampler:
        node(f"setsid taskset -c {hk} bash /root/rig/sample.sh {settle + 5} {meas - 10} /root/samples/{tag} > /dev/null 2>&1 < /dev/null &")
    dur = settle + meas
    with ThreadPoolExecutor(len(L_) + 1) as ex:
        side = ex.submit(during, d) if during else None
        list(ex.map(lambda lg: sh(lg, f"bash /root/lgstep.sh {tag} {priv('tpc-cass')} {P} {each} {conns} {THREADS} {K} {dur} {settle} {mode}",
                                  timeout=dur + 300), L_))
        if side: side.result()
    time.sleep(2)
    with ThreadPoolExecutor(len(L_) + 1) as ex:
        list(ex.map(lambda lg: fetch(lg, f"/root/out/{tag}*", f"{d}/{lg[4:]}"), L_))
        if sampler: ex.submit(fetch, "tpc-cass", f"/root/samples/{tag}/", f"{d}/node")
    fetch("tpc-cass", "/root/poll.tsv", d)
    s = stats.summarize(d, f"{d}/poll.tsv", mode, offered, cpuset, hk, meas)
    s.update(cell=cell, label=label, procs_per_lg=P, conns_per_proc=conns, loadgens=len(L_), tag=tag)
    # Arm proof (pre-registered): a TPC arm whose mechanism did not run is invalid, not a slow TPC arm.
    flags = state().get("arm_flags")
    if flags == "inline" and mode == "R" and not (s.get("inline_frac", 0) >= 0.99):
        s.setdefault("invalid", []).append(f"inline arm: only {s.get('inline_frac', 0):.1%} of reads ran inline")
    if flags == "wpin" and mode == "W":
        if not (s.get("routed_frac", 0) >= 0.99):
            s.setdefault("invalid", []).append(f"wpin arm: only {s.get('routed_frac', 0):.1%} of writes routed")
        if s.get("misrouted_puts", 0) > 0.001 * s.get("completed", 0) * MEAS:
            s.setdefault("invalid", []).append(f"wpin arm: {s.get('misrouted_puts')} misrouted puts")
    if flags == "seda" and (s.get("inline_frac") or 0) > 0 and mode == "R":
        s.setdefault("invalid", []).append("seda arm ran inline reads")
    json.dump(s, open(f"{d}/summary.json", "w"), indent=1, default=str)
    record("step", **s)
    log(f"step {cell}/{label} {mode} offered={offered} completed={s.get('completed', 0):.0f} p99={s.get('p99', float('nan')):.2f} "
        f"cpu/op={s.get('cpu_us_per_op', float('nan')):.1f}us lg={s.get('lg_max_core_busy', float('nan')):.0f}% "
        f"hk={s.get('hk_busy_max', float('nan')):.0f}% steady={s.get('steady')} ok={s.get('capacity_ok')} invalid={s.get('invalid')}")
    return s


def capsearch(cell, mode, est, extra=None, cpv=CONNS_PER_VCPU):
    """Capacity = highest valid, steady step with 0 failures, completed >= 99% offered, p99 <= 10 ms.

    Searched on offered rate directly: from the estimate, x1.25 up while passing or x0.8 down while failing, then
    bisect the pass/fail bracket to <= 4%. (Deriving rungs from an overload probe fails: deep overload lets Cassandra
    batch harder, so overload throughput overstates the latency-bounded capacity 2x+.) Saturated throughput is a
    separate overload step at 1.5x the capacity, reported as a secondary number.
    """
    est = max(est, 1000)
    step(cell, "warm", mode, 0.5 * est, meas=WARM - SETTLE, conns_per_vcpu=cpv)
    tried, passing = [], []
    def rung(r):
        if DRY and len(tried) >= 3: return False   # plumbing rehearsal: exercise the paths, not the precision
        s = step(cell, f"o{int(r)}", mode, r, conns_per_vcpu=cpv)
        if not s.get("steady") and not s.get("invalid"):
            s = step(cell, f"o{int(r)}-long", mode, r, meas=90, conns_per_vcpu=cpv)
        tried.append(s)
        ok = bool(s.get("steady") and not s.get("invalid") and s.get("capacity_ok"))
        if ok: passing.append(s)
        elif overloaded(s) and not DRY: recover(cell, mode, lo or 0.8 * r, cpv, len(tried))
        return ok
    lo = hi = None; r = est
    for _ in range(8):
        if rung(r):
            lo = r
            if hi: break
            r *= 1.25
        else:
            hi = r
            if lo or (DRY and len(tried) >= 3): break
            r *= 0.8
    while lo and hi and (hi - lo) / lo > 0.04 and not (DRY and len(tried) >= 3):
        mid = (lo + hi) / 2
        if rung(mid): lo = mid
        else: hi = mid
    cap = max((s["completed"] for s in passing), default=None)
    sat = step(cell, "saturation", mode, 1.5 * (cap or est), conns_per_vcpu=cpv)
    if extra and overloaded(sat) and not DRY: recover(cell, mode, cap or est, cpv, "-sat")
    out = {"cell": cell, "mode": mode, "capacity": cap, "bracket": [lo, hi], "saturated": sat.get("completed"), "conns_per_vcpu": cpv,
           "rungs": [(s["label"], s.get("completed"), s.get("p99"), s.get("capacity_ok"), s.get("steady"), s.get("invalid")) for s in tried]}
    for f in (extra or []):
        s = step(cell, f"load{f:.2f}", mode, f * (cap or est))
        out[f"load{f:.2f}"] = {k: s.get(k) for k in ("completed", "p50", "p99", "p999", "jvm_cores", "cpu_us_per_op", "ctxsw_per_op", "invalid", "steady")}
    record("capacity", **out)
    log(f"CAPACITY {cell} {mode}: {cap} bracket={lo}-{hi} (saturated {sat.get('completed')})")
    return out


# ---- phase 0: calibration ----------------------------------------------------------------------------------------
def c2c_groups(txt):
    m = [list(map(float, l.split())) for l in txt.strip().splitlines() if l.strip()]
    n, g = len(m), []
    for i in range(n):
        near = frozenset(j for j in range(n) if j == i or max(m[i][j], m[j][i]) < 380)
        if near not in g: g.append(near)
    return sorted((sorted(s) for s in g), key=min)


def spec(cs): return ",".join(map(str, sorted(cs)))


def l3_groups():
    """CPU groups sharing an L3, from c2c ping-pong. Noise can merge or split a group (overlapping "groups"): accept
    only two consecutive runs that agree and partition the CPUs. Raw matrices are all kept."""
    runs = []
    for i in range(4):
        t = node("cd /root/rig && ./c2c", timeout=1800)
        open(f"{RUN}/c2c{i + 1}.txt", "w").write(t)
        runs.append(c2c_groups(t))
        g = runs[-1]
        if len(runs) >= 2 and runs[-2] == g and sorted(sum(g, [])) == list(range(len(sum(g, [])))):
            return g
    raise RuntimeError(f"c2c layout not reproducible: {runs}")


def pick_points(groups):
    """Core points as unions of whole L3 groups (Hetzner layouts are uneven per instance), aiming at the plan's
    ≈ 8 / 16 / 32 vCPU. Hard limits: low >= 4, top <= 36, top/low >= 3, low < mid < top. Preference order: nested
    low ⊆ mid ⊆ top (the series adds L3 domains instead of swapping them); top/low near 4; low near 8; mid near
    sqrt(low*top); fewer groups (fewer L3 boundaries). None if nothing meets the limits."""
    from itertools import combinations
    from math import log, sqrt
    size = lambda c: sum(len(groups[i]) for i in c)
    cand = [frozenset(c) for r in range(1, len(groups) + 1) for c in combinations(range(len(groups)), r)
            if 4 <= size(c) <= 36]
    best, key = None, None
    for lo_ in cand:
        for tp in cand:
            if size(tp) < 3 * size(lo_): continue
            for mi in cand:
                if not size(lo_) < size(mi) < size(tp): continue
                k = (lo_ <= mi <= tp, -round(abs(log(size(tp) / size(lo_) / 4)), 2), -abs(size(lo_) - 8),
                     -round(abs(log(size(mi) / sqrt(size(lo_) * size(tp)))), 2), -len(lo_) - len(mi) - len(tp))
                if key is None or k > key: best, key = (lo_, mi, tp), k
    if best is None: return None
    return {name: sorted(sum((groups[i] for i in sorted(c)), [])) for name, c in zip(("low", "mid", "top"), best)}


def phase0():
    log("PHASE 0")
    man = {"lscpu": node("lscpu"), "kernel": node("uname -a"), "java": node("java -version 2>&1"),
           "siblings": node("cat /sys/devices/system/cpu/cpu*/topology/thread_siblings_list | sort -u"),
           "thp": node("cat /sys/kernel/mm/transparent_hugepage/enabled"),
           "trees": node("for t in /root/trees/*; do echo $t $(md5sum $t/build/apache-cassandra-*-SNAPSHOT.jar | cut -c1-32); done"),
           "loadgens": {lg: sh(lg, "nproc; md5sum /root/ecs-all.jar | cut -c1-32; chronyc tracking 2>/dev/null | grep -E 'System time|Last offset' || true") for lg in lgs()},
           "node_chrony": node("chronyc tracking 2>/dev/null | grep -E 'System time|Last offset' || true")}
    if DRY:
        sets = json.loads(os.environ["DRY_SETS"])   # {"hk": "0", "low": "1", "mid": "1-2", "top": "1-3"}
        man["c2c"] = "skipped (DRY)"
    else:
        g1 = l3_groups()
        man["l3_groups"] = g1
        hkg = next(x for x in g1 if 0 in x)
        rest = [x for x in g1 if x is not hkg]
        pts = pick_points(rest)
        if pts is None:
            raise RuntimeError(f"layout {g1}: no unions of whole L3 groups meet the core-point limits")
        sets = {"hk": spec(hkg), **{k: spec(v) for k, v in pts.items()}, "unconfined": spec(sum(rest, []))}
    sets.setdefault("unconfined", sets["top"])
    node(f"echo {sets['hk']} > /root/hk && /root/rig/irq.sh {sets['hk']}")
    save(hk=sets["hk"], sets=sets)
    man["sets"] = sets
    # H(N): hardware scaling on the exact cpusets
    H = {}
    for p in ("low", "mid", "top"):
        cl = " ".join(map(str, stats.cpus(sets[p])))
        H[p] = {k: node(f"/root/rig/calib {k} {5 if DRY else 20} {cl}").strip() for k in ("l2", "mem")}
    man["H"] = H
    json.dump(man, open(f"{RUN}/manifest.json", "w"), indent=1)
    record("manifest", **man)
    log(f"sets {sets} H {H}")

    # Loadgen ceiling: Cassandra on every non-housekeeping CPU, every loadgen at its process limit
    set_cpuset(sets["unconfined"])
    arm("head", "seda"); fill("R")
    per = 20_000 if DRY else 600_000
    s = step("p0/ceiling", "R", "R", per * len(lgs()), procs=state().get("max_procs", 4))
    busy = max(s.get("lg_max_core_busy", 100), 1)
    per_lg = s["completed"] / len(lgs()) * min(1.0, 70.0 / busy)
    net = s["completed"] * 70.0 / max(s.get("hk_busy_max", 1), 1)
    save(per_lg_ceiling=per_lg, net_ceiling=net)
    record("ceiling", per_lg_ceiling=per_lg, net_ceiling=net, step=s.get("label"), lg_busy=busy, hk_busy=s.get("hk_busy_max"))
    log(f"loadgen ceiling {per_lg:.0f}/lg at 70% busiest core; network-path ceiling {net:.0f}")

    # Observer overhead: Cassandra CPU over 30 s idle with and without the poller
    on = node("P=$(/root/rig/cass.sh pid); a=$(awk '{print $14+$15}' /proc/$P/stat); sleep 30; b=$(awk '{print $14+$15}' /proc/$P/stat); echo $((b-a))")
    node("pkill -f '[P]oll.java' || true")
    off = node("P=$(/root/rig/cass.sh pid); a=$(awk '{print $14+$15}' /proc/$P/stat); sleep 30; b=$(awk '{print $14+$15}' /proc/$P/stat); echo $((b-a))")
    record("observer_idle", ticks_with_poller=int(on), ticks_without=int(off))
    log(f"observer idle: {on.strip()} ticks/30s with poller vs {off.strip()} without")

    # Low point trunk capacity (fleet sizing; equivalence baselines)
    set_cpuset(sets["low"]); n = len(stats.cpus(sets["low"]))
    est = {"R": (20_000 if DRY else 56_000 * n), "W": (10_000 if DRY else 33_000 * n)}
    caps = {}
    for mode in ("R", "W"):
        arm("head", "seda"); fill(mode)
        caps[mode] = capsearch(f"p0/low-default-{mode}", mode, est[mode])["capacity"] or est[mode]
        if mode == "R":
            # ABBA, so warm-up drift is not mistaken for sampler cost
            obs = [step("p0/observer", f"{name}-{i}", "R", 0.8 * caps["R"], sampler=(name == "with"))
                   for i, name in enumerate(("with", "without", "without", "with"))]
            w = [o.get("cpu_us_per_op") for o in obs if o["label"].startswith("with-")]
            wo = [o.get("cpu_us_per_op") for o in obs if o["label"].startswith("without-")]
            record("observer_loaded", with_sampler=w, without=wo)
            for c in (1, 8, 32):
                step("p0/connections", f"c{c}", "R", 0.5 * caps["R"], conns_per_vcpu=c)
    save(cap_low=caps)

    # Live-set == startup-set (2%), else the grid must use restarts
    eq = {}
    for mode, k, v in (("R", "ntr", 2 * n), ("W", "cw", max(2, 8 * n))):
        arm("head", "seda", **{k: v}); fill(mode)
        a = capsearch(f"p0/equiv-{mode}-startup", mode, caps[mode])["capacity"]
        arm("head", "seda"); fill(mode); knob(k, v)
        b = capsearch(f"p0/equiv-{mode}-live", mode, caps[mode])["capacity"]
        eq[mode] = {"startup": a, "live": b, "ok": bool(a and b and abs(a - b) / a <= 0.02)}
    save(live_ok=all(e["ok"] for e in eq.values()))
    record("equivalence", **eq)
    log(f"live vs startup: {eq}")

    # Fleet: enough loadgens for 1.25 x the linear top-point estimate
    top_n = len(stats.cpus(sets["top"]))
    est_top = caps["R"] * top_n / n
    need = math.ceil(1.25 * est_top / per_lg)
    save(lg_needed=need, est_top_R=est_top)
    record("fleet", need=need, have=len(lgs()), est_top_R=est_top, per_lg=per_lg, net_ceiling=net)
    log(f"fleet: need {need} loadgens for {est_top:.0f} x 1.25, have {len(lgs())}; network ceiling {net:.0f}")


# ---- phase A: trunk HEAD scaling + tuned SEDA grid ---------------------------------------------------------------------
GRID = {"R": [("ntr", "cr", a, b) for a in ("N", "2N", "128") for b in ("32", "2N")],
        "W": [("cw", "shards", a, b) for a in ("N", "32", "8N") for b in ("N", "4N")]}
DEFAULTS = {"ntr": 128, "cr": 32, "cw": 32}


def val(expr, n, knob=None):
    v = {"N": n, "2N": 2 * n, "4N": 4 * n, "8N": 8 * n}.get(expr, None) or int(expr)
    # Cassandra refuses concurrent_reads/concurrent_writes below 2 (DatabaseDescriptor); clamp, and the grid records it.
    return max(v, 2) if knob in ("cr", "cw") else v


def grid(point, mode):
    """Screen every grid config against the latency bound, confirm the best two by a full capacity search.

    Screening = two steps per config at 1.00x and 1.15x the default's capacity, ranked by (passes at 1.15x, passes at
    1.00x, lower p99 at 1.15x). Ranking by overload throughput would favour configs that batch harder under deep
    queues but miss the p99 bound. Knobs are set live when Phase 0 showed live == startup, else by restart.
    """
    n = len(stats.cpus(state()["sets"][point]))
    arm("head", "seda"); fill(mode)
    st = state(); est = st["cap_low"][mode] * n / len(stats.cpus(st["sets"]["low"]))
    base = capsearch(f"A/{point}/{mode}/default", mode, est)
    ref = base["capacity"] or est
    screened = []
    for k1, k2, a, b in GRID[mode]:
        cfg = {k1: val(a, n, k1), k2: val(b, n, k2)}
        tag = f"{k1}{cfg[k1]}-{k2}{cfg[k2]}"
        if not state().get("live_ok", True):
            arm("head", "seda", **cfg); fill(mode)
            # A fresh JVM is not JIT-compiled; at full rate it builds a backlog it never clears. Same warm-up as capsearch.
            step(f"A/{point}/{mode}/grid", f"{tag}-warm", mode, 0.5 * ref, meas=WARM - SETTLE)
        else:
            for k, v in cfg.items(): knob(k, v)
        r = [step(f"A/{point}/{mode}/grid", f"{tag}-x{f:.2f}", mode, f * ref) for f in (1.00, 1.15)]
        ok = [bool(x.get("capacity_ok") and x.get("steady") and not x.get("invalid")) for x in r]
        screened.append(((ok[1], ok[0], -(r[1].get("p99") or 1e9)), (k1, a, k2, b), cfg))
    if state().get("live_ok", True):
        arm("head", "seda"); fill(mode)   # leave the node on defaults
    screened.sort(key=lambda x: x[0], reverse=True)
    record("grid_screen", point=point, mode=mode, ref=ref, screened=[(k, r, cfg) for k, r, cfg in screened])
    best = {"capacity": base["capacity"], "rule": "default", "cfg": {}}
    for _, rule, cfg in screened[:2]:
        arm("head", "seda", **cfg); fill(mode)
        c = capsearch(f"A/{point}/{mode}/confirm-{'-'.join(map(str, rule))}", mode, ref)
        if (c["capacity"] or 0) > (best["capacity"] or 0):
            best = {"capacity": c["capacity"], "rule": rule, "cfg": cfg}
    record("best_seda", point=point, mode=mode, tree="head", **best)
    log(f"BEST SEDA {point} {mode}: {best}")
    return best


def apply_rule(rule, n):
    if rule == "default": return {}
    k1, a, k2, b = rule
    return {k1: val(a, n, k1), k2: val(b, n, k2)}


def phaseA():
    log("PHASE A"); st = state(); sets = st["sets"]
    best = {}
    # SEED_A=<earlier run dir on the same node>: reuse its finished low-point grids (their ledger rows and raw steps
    # are copied into this run first); everything else, including the low-point drift re-run, is measured anew.
    seeded = {}
    if os.environ.get("SEED_A"):
        for l in open(f"{os.environ['SEED_A']}/ledger.jsonl"):
            r = json.loads(l)
            if r.get("kind") == "best_seda" and r.get("point") == "low":
                seeded[("low", r["mode"])] = {k: r[k] for k in ("capacity", "rule", "cfg")}
        log(f"seeded low-point grids from {os.environ['SEED_A']}: {seeded}")
    for point in ("low", "top"):
        set_cpuset(sets[point])
        for mode in ("R", "W"):
            best[(point, mode)] = seeded.get((point, mode)) or grid(point, mode)
    set_cpuset(sets["mid"]); n = len(stats.cpus(sets["mid"]))
    for mode in ("R", "W"):
        cands = {"default": {}}
        for p in ("low", "top"):
            r = best[(p, mode)]["rule"]
            cands["default" if r == "default" else "-".join(map(str, r))] = apply_rule(r if r == "default" else tuple(r), n)
        bm = {"capacity": None}
        for name, cfg in cands.items():
            arm("head", "seda", **cfg); fill(mode)
            est = st["cap_low"][mode] * n / len(stats.cpus(sets["low"]))
            c = capsearch(f"A/mid/{mode}/{name}", mode, est)
            if (c["capacity"] or 0) > (bm["capacity"] or 0): bm = {"capacity": c["capacity"], "rule": name, "cfg": cfg}
        best[("mid", mode)] = bm
        record("best_seda", point="mid", mode=mode, tree="head", **bm)
    # drift: low point re-run with its best config, after the top point
    set_cpuset(sets["low"])
    for mode in ("R", "W"):
        arm("head", "seda", **best[("low", mode)]["cfg"]); fill(mode)
        c = capsearch(f"A/low/{mode}/rerun", mode, best[("low", mode)]["capacity"])
        first = best[("low", mode)]["capacity"]
        record("drift", mode=mode, first=first, rerun=c["capacity"], ok=bool(first and c["capacity"] and abs(c["capacity"] - first) / first <= 0.03))
    # bridging: merge-base vs HEAD at the top point, best config
    set_cpuset(sets["top"])
    for mode in ("R", "W"):
        arm("base", "seda", **best[("top", mode)]["cfg"]); fill(mode)
        c = capsearch(f"A/top/{mode}/bridge-base", mode, best[("top", mode)]["capacity"])
        record("bridge", mode=mode, head=best[("top", mode)]["capacity"], base=c["capacity"])
    save(best={f"{p}/{m}": v for (p, m), v in best.items()})
    # after-A gate (pre-registered): E(top) >= 0.90 on both workloads -> reduced B, no C
    H = state()["H"] if "H" in state() else json.load(open(f"{RUN}/manifest.json"))["H"]
    def hval(p): return float(H[p]["l2"].split("ops_per_s=")[1].split()[0])
    nl, nt = len(stats.cpus(sets["low"])), len(stats.cpus(sets["top"]))
    E = {}
    for mode in ("R", "W"):
        sl, stp = best[("low", mode)]["capacity"], best[("top", mode)]["capacity"]
        E[mode] = (stp / sl) / (nt / nl) / (hval("top") / hval("low")) if sl and stp else None
    reduced = all(e is not None and e >= 0.90 for e in E.values())
    save(E_after_A=E, reduced_B=reduced)
    record("gate_after_A", E=E, reduced_B=reduced)
    log(f"GATE after A: E(top)={E} -> {'reduced B, no C' if reduced else 'full B and C'}")


# ---- phase B: branch arms ------------------------------------------------------------------------------------------
TPC = {"R": "inline", "W": "wpin"}


def phaseB(points=("low", "top")):
    log("PHASE B"); st = state(); sets, best = st["sets"], st["best"]
    order = ["seda", "tpc"] if st.get("reduced_B") else ["seda", "tpc", "tpc", "seda"]
    for point in points:
        set_cpuset(sets[point])
        for mode in ("R", "W"):
            S = best[f"{point}/{mode}"]
            cfg = dict(S["cfg"])
            seen = {}
            for a in order:
                seen[a] = seen.get(a, 0) + 1
                flags = "seda" if a == "seda" else TPC[mode]
                c = dict(cfg)
                if flags == "wpin": c.pop("shards", None)   # wpin fixes one memtable shard per pinned thread
                arm("branch", flags, **c); fill(mode)
                capsearch(f"B/{point}/{mode}/{a}-r{seen[a]}", mode, S["capacity"] or 1000, extra=(0.40, 0.80))
    set_cpuset(sets["top"])
    for mode in ("R", "W"):
        arm("base", "seda", **best[f"top/{mode}"]["cfg"]); fill(mode)
        capsearch(f"B/top/{mode}/base", mode, best[f"top/{mode}"]["capacity"] or 1)


def phaseC():
    st = state()
    if st.get("reduced_B"):
        log("PHASE C skipped by the after-A gate"); return
    log("PHASE C"); sets, best = st["sets"], st["best"]
    set_cpuset(sets["top"]); S = best["top/R"]
    for a, flags in (("seda", "seda"), ("tpc", "inline")):
        for cpv in (1, 32):
            arm("branch", flags, **S["cfg"]); fill("R")
            capsearch(f"C/top/R/{a}-conn{cpv}", "R", S["capacity"] or 1000, cpv=cpv)


def phaseS():
    """DRY smoke: every code path once at small scale (grid screen + confirm, both TPC arms, a C cell)."""
    log("PHASE S (smoke)"); sets = state()["sets"]
    set_cpuset(sets["low"]); n = len(stats.cpus(sets["low"]))
    GRID["R"] = GRID["R"][:2]; GRID["W"] = GRID["W"][:2]
    b = {f"{p}/{m}": grid("low", m) for p in ("low",) for m in ("R", "W")}
    b.update({f"top/{m}": v for m, v in ((k.split("/")[1], v) for k, v in b.items())})
    save(best=b, reduced_B=True)
    phaseB(points=("low",))
    save(reduced_B=False); phaseC()


def phaseI():
    """Re-apply node-level setup from a seeded state (a run that reuses an earlier run's Phase 0 results)."""
    st = state(); log(f"PHASE I: seeded state, hk={st['hk']}")
    node(f"echo {st['hk']} > /root/hk && /root/rig/irq.sh {st['hk']}")


# ---- phase L: client latency gap (client-latency-gap/task_plan.md, pre-registered 2026-12-02) -----------------------
LCPUS = 8
L_ARMS = {"A": (2, 32), "B": (8, 8), "C": (2, 8), "D": (8, 2)}   # stress procs per loadgen, connections per proc


def l_sets(groups, siblings):
    """Housekeeping = the L3 group holding CPU 0; Cassandra = LCPUS CPUs of the smallest other group that is big
    enough, else of the remaining CPUs. With a single L3 group, split by physical core so no core is shared."""
    hkg = next(x for x in groups if 0 in x)
    rest = [x for x in groups if x is not hkg]
    if rest:
        whole = [x for x in rest if len(x) >= LCPUS]
        pool = min(whole, key=len) if whole else sorted(sum(rest, []))
        if len(pool) < LCPUS: raise RuntimeError(f"layout {groups}: fewer than {LCPUS} CPUs outside housekeeping")
        return {"hk": spec(hkg), "low": spec(pool[:LCPUS])}
    cores = sorted({tuple(stats.cpus(l)) for l in siblings.split()}, key=min)
    per = len(cores[0])
    need = 4 // per + LCPUS // per
    if len(cores) < need: raise RuntimeError(f"single L3 group with {len(cores)} cores: cannot fit hk + {LCPUS}")
    return {"hk": spec(sum(map(list, cores[:4 // per]), [])), "low": spec(sum(map(list, cores[4 // per:need]), []))}


def l_stop(arm, rep, s):
    """Pre-registered stop rules: a broken precondition ends the run (teardown), it is not debugged live."""
    if s.get("invalid"): return f"{arm}{rep} invalid: {s['invalid']}"
    if overloaded(s): return f"{arm}{rep} overloaded (completed {s.get('completed', 0):.0f}, gc {s.get('gc_pause_frac', 0):.1%})"
    if DRY or rep != 1: return None
    if arm == "A" and not s.get("p99", 0) >= 10: return f"not reproduced: A1 p99 {s.get('p99'):.2f} ms < 10 ms"
    if arm == "C" and not s.get("p99", 99) <= 5: return f"no contrast: C1 p99 {s.get('p99'):.2f} ms > 5 ms"
    return None


def l_setup(ph, rate, extra, start=True):
    """Shared by phases L and M: CPU sets, manifest, a fresh SEDA-default node with the R dataset, ramped warm-up."""
    log(f"PHASE {ph}")
    if len(lgs()) != 4: raise RuntimeError(f"phase {ph} is designed for 4 loadgens, have {len(lgs())}")
    sib = node("cat /sys/devices/system/cpu/cpu*/topology/thread_siblings_list | sort -u")
    if DRY:
        g, sets = [], json.loads(os.environ["DRY_SETS"])
    else:
        g = l3_groups(); sets = l_sets(g, sib)
    node(f"echo {sets['hk']} > /root/hk && /root/rig/irq.sh {sets['hk']}")
    save(hk=sets["hk"], sets=sets)
    man = {"l3_groups": g, "siblings": sib, "sets": sets, "lscpu": node("lscpu"), "java": node("java -version 2>&1"),
           "trees": node("for t in /root/trees/*; do echo $t $(md5sum $t/build/apache-cassandra-*-SNAPSHOT.jar | cut -c1-32); done"),
           "loadgens": {lg: sh(lg, "nproc; md5sum /root/ecs-all.jar | cut -c1-32; java -version 2>&1 | head -1") for lg in lgs()},
           **extra}
    json.dump(man, open(f"{RUN}/manifest.json", "w"), indent=1)
    record("manifest", **man)
    log(f"sets {sets}")
    set_cpuset(sets["low"])
    if start: l_arm(ph, "head", "seda", rate)


def l_arm(ph, tree, flags, rate):
    """Fresh node on one arm with the R dataset, then a ramped warm-up (one step to 0.5x on a cold JVM queued 600k
    requests in core-scaling)."""
    arm(tree, flags); fill("R")
    for f in (1 / 6, 1 / 3, 1 / 2):
        step(f"{ph}/warm-{tree}-{flags}", f"warm{int(f * rate)}", "R", f * rate, meas=WARM - SETTLE, procs=2, conns=8)


def l_log(name, P, c, s):
    log(f"{name} procs={P * len(lgs())} conns={P * len(lgs()) * c}: p50={s.get('p50', 0):.2f} p99={s.get('p99', 0):.2f} "
        f"srv_p99={s.get('server_p99_ms', 0):.2f} node_recvq={s.get('node_recvq_mean', float('nan')):.0f} "
        f"node_sendq={s.get('node_sendq_mean', float('nan')):.0f} lg_recvq={s.get('lg_recvq_mean', float('nan')):.0f} "
        f"hot_thread={s.get('lg_hot_thread_pct', float('nan')):.0f}% ({s.get('lg_hot_thread')}) stw={s.get('lg_stw_frac_max', float('nan')):.2%}")


def phaseL():
    """Same server load (total connections, offered rate), different client layouts: A vs B and C vs D differ only
    in how the client spreads its connections over processes."""
    rate = 20_000 if DRY else 290_000
    l_setup("L", rate, {"rate": rate, "arms": L_ARMS})
    for rep in (1, 2):
        for a, (P, c) in L_ARMS.items():
            s = step("L", f"{a}{rep}", "R", rate, procs=P, conns=c)
            l_log(f"L {a}{rep}", P, c, s)
            why = l_stop(a, rep, s)
            if why:
                record("l_stop", reason=why)
                raise RuntimeError(f"stop rule: {why}")
    log("PHASE L done")


M_RATES = (145_000, 220_000)          # below the 8-vCPU point's ~290k knee (p99 0.86 ms at 145k, 64 conns)
M_CONNS = (8, 32, 128)                 # per process; 8 procs -> 64 / 256 / 1024 connections


def m_stop(rate, cpp, rep, s):
    if s.get("invalid"): return f"{rate}/{cpp}x{rep} invalid: {s['invalid']}"
    if overloaded(s): return f"{rate}/{cpp}x{rep} overloaded (completed {s.get('completed', 0):.0f})"
    if not DRY and rep == 1 and rate == M_RATES[0] and cpp == M_CONNS[0] and not s.get("p99", 99) <= 2:
        return f"baseline differs: {rate} at 64 conns p99 {s.get('p99'):.2f} ms > 2 ms"
    return None


def phaseM():
    """Connection count below saturation (client-latency-gap/task_plan.md §Run cl2): same client layout (8 procs),
    64 / 256 / 1024 connections at two rates below the knee."""
    rates = (10_000, 15_000) if DRY else M_RATES
    l_setup("M", 2 * rates[0], {"rates": rates, "conns_per_proc": M_CONNS})
    for rep in (1, 2):
        for rate in rates:
            for c in M_CONNS:
                s = step("M", f"r{rate // 1000}k-c{8 * c}-{rep}", "R", rate, procs=2, conns=c)
                l_log(f"M r{rate // 1000}k c{8 * c} rep{rep}", 2, c, s)
                why = m_stop(rate, c, rep, s)
                if why:
                    record("l_stop", reason=why)
                    raise RuntimeError(f"stop rule: {why}")
    log("PHASE M done")


N_RATE = 220_000
N_PARTS = (("head", "seda"), ("branch", "seda"), ("branch", "inline"))


def n_stop(part, c, rep, s, base):
    if s.get("invalid"): return f"{part} c{8 * c}x{rep} invalid: {s['invalid']}"
    if overloaded(s): return f"{part} c{8 * c}x{rep} overloaded (completed {s.get('completed', 0):.0f})"
    if DRY or part != 0 or rep != 1: return None
    if c == 8 and not s.get("p99", 99) <= 2: return f"baseline differs: c64 p99 {s.get('p99'):.2f} ms > 2 ms"
    if c == 32 and not s.get("p99", 0) - base >= 1: return f"not reproduced: c256 p99 {s.get('p99'):.2f} ms vs c64 {base:.2f} ms"
    return None


def phaseN():
    """Mechanism of the connection cost (client-latency-gap/task_plan.md §Run cl3): 64 vs 256 connections at 220k on
    trunk, on the branch with TPC flags off, and on the branch with reads run inline on the event loop. Each step
    also captures packets at both ends, scheduler run-queue wait and TCP counters (sample.sh, lgstep.sh)."""
    rate = 20_000 if DRY else N_RATE
    l_setup("N", 2 * (10_000 if DRY else 145_000), {"rate": rate, "parts": N_PARTS})
    for i, (tree, flags) in enumerate(N_PARTS):
        if i: l_arm("N", tree, flags, 2 * (10_000 if DRY else 145_000))
        base = None
        for rep in (1, 2):
            for c in (8, 32):
                s = step(f"N/{tree}-{flags}", f"c{8 * c}-{rep}", "R", rate, procs=2, conns=c)
                l_log(f"N {tree}/{flags} c{8 * c} rep{rep}", 2, c, s)
                if c == 8 and rep == 1: base = s.get("p99")
                why = n_stop(i, c, rep, s, base)
                if why:
                    record("l_stop", reason=why)
                    raise RuntimeError(f"stop rule: {why}")
    log("PHASE N done")


# ---- phase E: platform or server? (client-latency-gap/task_plan.md §Run net1, pre-registered 2026-12-02) -------------
E_RATES = (145_000, 220_000)
E_CONNS = (64, 256)
E_REQ, E_RESP = 105, 274           # bytes per request / response on the wire in cl3b (one message per segment)
E_WARM, E_MEAS = 10, 30


def hcap(d, delay, secs=2, port=9042):
    """Headers-only capture of every connection on `port`, on the node and every loadgen at once, `delay` s from now.
    Matching the same TCP bytes at both ends gives one-way delay per direction (owd.py); the pcaps stay on the
    orchestrator and are reduced after teardown."""
    hosts = ["tpc-cass"] + lgs()
    hk = state()["hk"]
    def one(h):
        peer = priv(lgs()[0]) if h == "tpc-cass" else priv("tpc-cass")
        pin = f"taskset -c {hk} " if h == "tpc-cass" else ""
        sh(h, f"sleep {delay}; IF=$(ip -o route get {peer} | sed -n 's/.* dev \\([^ ]*\\).*/\\1/p'); rm -f /dev/shm/hcap.*; "
              f"ip -o route get {peer} | sed -n 's/.* src \\([^ ]*\\).*/\\1/p' > /dev/shm/hcap.ip; nstat -n; {pin}timeout {secs} tcpdump -i $IF -s 96 -B 262144 -w /dev/shm/hcap.pcap 'tcp port {port}' 2> /dev/shm/hcap.log; "
              f"nstat -z TcpInSegs TcpOutSegs > /dev/shm/hcap.nstat; true", timeout=delay + secs + 120)
        fetch(h, "/dev/shm/hcap.*", f"{d}/hcap/{h}")
        sh(h, "rm -f /dev/shm/hcap.*", check=False)
    with ThreadPoolExecutor(len(hosts)) as ex:
        list(ex.map(one, hosts))


def e_step(label, rate, conns):
    """Echo step: every loadgen runs one open-loop client with conns/4 connections at rate/4."""
    L_ = lgs()
    STEP_N[0] += 1
    tag = f"{PHASE[0]}{STEP_N[0]:04d}"
    d = f"{RUN}/E/echo/{label}"
    os.makedirs(d, exist_ok=True)
    each_c, each_r, th = conns // len(L_), rate // len(L_), 4
    cmd = (f"/root/netecho c {priv('tpc-cass')} 9042 {each_c} {th} {each_r} {E_WARM} {E_MEAS} {E_REQ} {E_RESP} "
           f"> /root/{tag}.json 2> /root/{tag}.err; echo rc=$?")
    with ThreadPoolExecutor(len(L_) + 1) as ex:
        cap = ex.submit(hcap, d, 2 + E_WARM + 8)
        rcs = list(ex.map(lambda lg: sh(lg, cmd, timeout=E_WARM + E_MEAS + 120).strip(), L_))
        cap.result()
    per, invalid = {}, []
    for lg, rc in zip(L_, rcs):
        out = sh(lg, f"cat /root/{tag}.json /root/{tag}.err", check=False)
        try:
            r = json.loads(out.splitlines()[0])
        except Exception:
            invalid.append(f"{lg}: no result ({rc}): {out[:200]}"); continue
        per[lg] = r
        if rc != "rc=0" or r["received"] != r["sent"]: invalid.append(f"{lg}: {rc}, sent {r['sent']} received {r['received']}")
        if r["late_sends"] > 0.001 * r["sent"]: invalid.append(f"{lg}: {r['late_sends']} of {r['sent']} sends late > 1 ms")
    p = lambda k: [r[k] for r in per.values()]
    s = {"cell": "E/echo", "label": label, "tag": tag, "rate": rate, "conns": conns, "per_lg": per, "invalid": invalid,
         "p50": sum(p("p50_ms")) / len(per) if per else None, "p99_max": max(p("p99_ms")) if per else None,
         "client_cpu_max_pct": max(p("thread_cpu_max_pct")) if per else None}
    json.dump(s, open(f"{d}/summary.json", "w"), indent=1)
    record("step", **s)
    log(f"step E/echo/{label} rate={rate} conns={conns}: p50={s['p50'] or float('nan'):.3f} p99max={s['p99_max'] or float('nan'):.3f} "
        f"client_thread={s['client_cpu_max_pct'] or float('nan'):.0f}% invalid={invalid}")
    return s


def phaseE():
    """Part 1, no Cassandra: an echo server on Cassandra's CPUs answers the same request/response sizes at the same
    rates and connection counts. Part 2: trunk at 220k, 64 vs 256 connections, as cl3b part 1. Every step also takes
    a headers-only capture on all hosts at once (one-way delay per direction)."""
    rates = (10_000, 15_000) if DRY else E_RATES
    l_setup("E", 2 * (10_000 if DRY else 145_000), {"rates": rates, "conns": E_CONNS, "sizes": (E_REQ, E_RESP),
            "netecho_md5": {h: sh(h, "md5sum /root/netecho /root/rig/netecho 2>/dev/null | cut -c1-32").split() for h in ["tpc-cass"] + lgs()}},
            start=False)
    st = state()
    n = len(stats.cpus(st['cpuset']))
    up = node(f"cp /root/rig/netecho /root/netecho; setsid taskset -c {st['cpuset']} /root/netecho s 9042 {n} "
              f"{E_REQ} {E_RESP} > /root/netecho.log 2>&1 < /dev/null & sleep 1; ss -Htln '( sport = :9042 )' | wc -l").strip()
    if up != str(n): raise RuntimeError(f"echo server: {up} listeners on 9042, wanted {n}")
    log(f"echo server up on {st['cpuset']}: {n} listeners")
    try:
        for rep in (1, 2):
            for rate in rates:
                for c in E_CONNS:
                    s = e_step(f"r{rate // 1000}k-c{c}-{rep}", rate, c)
                    if s["invalid"]:
                        record("l_stop", reason=f"echo invalid: {s['invalid']}")
                        raise RuntimeError(f"stop rule: echo step invalid: {s['invalid']}")
    finally:
        node("pkill -x netecho; sleep 1; ! pgrep -x netecho", check=False)
    rate = 20_000 if DRY else N_RATE
    l_arm("E", "head", "seda", 2 * (10_000 if DRY else 145_000))
    base = None
    for rep in (1, 2):
        for c in (8, 32):
            s = step("E/head-seda", f"c{8 * c}-{rep}", "R", rate, procs=2, conns=c,
                     during=lambda d: hcap(d, SETTLE + 20))
            l_log(f"E head/seda c{8 * c} rep{rep}", 2, c, s)
            if c == 8 and rep == 1: base = s.get("p99")
            why = n_stop(0, c, rep, s, base)
            if why:
                record("l_stop", reason=why)
                raise RuntimeError(f"stop rule: {why}")
    log("PHASE E done")


# ---- phase Q: core scaling rev 4 (task_plan.md §Revision 4, frozen 2026-12-02) -----------------------------------------
Q_LGS, Q_PROCS, Q_CONNS = 8, 2, 64          # 8 loadgens x 2 stress procs x 4 connections = 64 at every point
Q_UP, Q_TOL, Q_MAX_RUNGS = 1.15, 0.03, 16
# Per vCPU: the L3 layout decides the low point's size per instance (q2: 6 vCPU).
Q_LOW_EST_PER_CPU = 51_875                  # rev 3's 8-vCPU defaults capacity at 10 ms (415k) / 8
# Either host type: the 4800-BogoMIPS host uses ~17% more CPU per read than the 4393 one (client-latency-gap cl3).
Q_BASELINE_MIN_PER_CPU = 33_000            # 0.8 x the 4800 host's expected ~41k (q2's 4393 node: 48k)
Q_PILOT_SPREAD = 1.07
Q_GATE_INVALID = [0]                        # rungs invalid on a loadgen/steal gate; the second stops the run
Q_RESTART_P99_MS = 1000
Q_START = 0.80                              # first search per arm and point starts below the expected edge
Q_UP_REPEAT, Q_REPEAT_START = 1.03, 0.94    # repeats approach the known edge from just below, in 3% steps
Q_REF_RATE_PER_CPU, Q_REF_CPU_US = 25_000, 45.0   # q1's 4393 node: 35.4 us/read at 207.5k; x1.17 = 41.4


def q_ok(s):
    return bool(s.get("cliff_ok") and s.get("steady") and not s.get("invalid"))


def q_arm(cell, tree, flags, rate):
    """Fresh JVM on the arm with the R dataset, then a ramped warm-up: a single step to 0.5x on a cold JVM queued
    600k requests in rev 3."""
    arm(tree, flags); fill("R")
    for f in (1 / 6, 1 / 3, 1 / 2):
        step(f"{cell}/warm", f"w{int(f * rate)}", "R", f * rate, settle=10, meas=20)


def q_gate(s):
    bad = [x for x in s.get("invalid", []) if x.startswith(("loadgen busiest", "steal"))]
    if bad:
        Q_GATE_INVALID[0] += 1
        if Q_GATE_INVALID[0] >= 2:
            raise StopRule(f"loadgen/steal gate failed twice: {bad}")


class StopRule(RuntimeError):
    pass


def cliff_search(cell, tree, flags, est, up=None):
    """Capacity = the highest offered rate the server keeps up with: completed >= 99% of offered, steady, 0 errors,
    p99 <= 50 ms (sanity cap only). Ramp x1.15 from est until a rung fails (/1.15 while the first rung fails), bisect
    to <= 3%, then re-run the last pass and the first fail once; capacity = highest rung that passed every time it
    ran, and ran at least twice. A pass that fails its re-run becomes the upper bound and the search goes on below.

    A deep failed rung's backlog poisons the next rungs (q1: p99 10x rev 3's at the same rate and CPU per read), so the
    arm restarts (ramped) after any rung with p99 > 1 s or deep overload. A repeat search, whose edge is known, passes
    up=1.03 and starts just below it, so its failed rungs are shallow. Only a rung that would pass gets the 90 s
    re-run for unsteadiness."""
    up = up or Q_UP
    runs, rungs = {}, []
    def rung(r):
        if len(rungs) >= Q_MAX_RUNGS: raise StopRule(f"{cell}: {Q_MAX_RUNGS} rungs without a confirmed capacity")
        n = len(runs.get(r, [])) + 1
        s = step(cell, f"o{r}-{n}", "R", r)
        if s.get("cliff_ok") and not s.get("steady") and not s.get("invalid"):
            s = step(cell, f"o{r}-{n}-long", "R", r, meas=90)
        q_gate(s)
        ok = q_ok(s)
        runs.setdefault(r, []).append(ok); rungs.append(s)
        if not ok and not DRY and (overloaded(s) or (s.get("p99") or 0) > Q_RESTART_P99_MS):
            log(f"{cell}: backlog at {r} (p99 {s.get('p99', 0):.0f} ms), restarting the arm")
            q_arm(cell, tree, flags, r / up)
        return ok
    lo = hi = None; r = int(est)
    while True:
        while lo is None or hi is None:
            if rung(r): lo, r = r, int(r * up)
            else: hi, r = r, int(r / up)
        while (hi - lo) / lo > Q_TOL:
            mid = (lo + hi) // 2
            if rung(mid): lo = mid
            else: hi = mid
        if len(runs[hi]) < 2: rung(hi)                     # confirm the fail
        if rung(lo): break                                 # confirm the pass
        hi, lo = lo, max((x for x, v in runs.items() if x < lo and all(v)), default=None)
        r = int(hi / up)
    confirmed = [x for x, v in runs.items() if len(v) >= 2 and all(v)]
    cap = max(confirmed, default=None)
    done = [s for s in rungs if s["offered"] == cap and q_ok(s)]
    out = {"cell": cell, "tree": tree, "flags": flags, "capacity": cap,
           "completed": sum(s["completed"] for s in done) / len(done) if done else None,
           "runs": {str(k): v for k, v in sorted(runs.items())},
           "rungs": [(s["label"], s["offered"], s.get("completed"), s.get("p99"), s.get("cliff_ok"), s.get("steady"), s.get("invalid")) for s in rungs]}
    record("q_capacity", **out)
    log(f"CAPACITY {cell}: {cap} (runs {out['runs']})")
    return out


def q_verdict(caps, H, n_low, n_top):
    """caps: {(point, arm, i): capacity} in run order. Rounds pair searches adjacent in time: low (A3, B1), (B2, A4);
    top (A1, B1), (B2, A2). The inline-reads verdict uses only trunk-vs-branch ratios on one node. E (trunk scaling
    per vCPU) is reported raw and H-corrected; H is too erratic to decide on, and raw E can only understate SEDA's
    scaling, so only raw E >= 0.90 is a SEDA verdict."""
    lowA = [caps[("low", "A", i)] for i in (1, 2, 3, 4)]
    lowB = [caps[("low", "B", i)] for i in (1, 2)]
    topA = [caps[("top", "A", i)] for i in (1, 2)]
    topB = [caps[("top", "B", i)] for i in (1, 2)]
    if None in lowA + lowB + topA + topB: return {"verdict": "invalid: a search has no capacity", "caps": caps}
    h = H["top"] / H["low"]
    low_round_A = [sum(lowA[:3]) / 3, lowA[3]]
    E = [(topA[r] / low_round_A[r]) / (n_top / n_low) for r in (0, 1)]
    E_H = [e / h for e in E]
    G_low = [lowB[0] / lowA[2], lowB[1] / lowA[3]]
    G_top = [topB[0] / topA[0], topB[1] / topA[1]]
    ratio = [G_top[r] / G_low[r] for r in (0, 1)]
    both = lambda f: all(f(r) for r in (0, 1))
    if both(lambda r: G_top[r] >= 1.15 and ratio[r] >= 1.10): tpc = "inline reads gain grows with cores"
    elif both(lambda r: G_low[r] >= 1.10 and G_top[r] >= 1.10 and ratio[r] < 1.10): tpc = "constant gain, not scaling"
    elif both(lambda r: G_top[r] < 1.05): tpc = "no gain"
    else: tpc = "inconclusive"
    if both(lambda r: E[r] >= 0.90): seda = "SEDA does not limit scaling"
    elif both(lambda r: E[r] <= 0.80): seda = "trunk scales sublinearly (SEDA and hardware not separated)"
    else: seda = "inconclusive"
    drift = abs(lowA[3] - sum(lowA[:3]) / 3) / (sum(lowA[:3]) / 3)
    return {"E": E, "E_H": E_H, "G_low": G_low, "G_top": G_top, "G_ratio": ratio, "seda": seda, "tpc": tpc,
            "drift": drift, "drift_ok": drift <= 0.03, "H_ratio": h}


def phaseQ():
    """Rev 4: reads, low vs top vCPU (≈ 8 / 32, set by the L3 layout), 64 connections at both, trunk (A) vs branch with inline reads (B).
    Order: low A A A B B, top A B B A, low A (drift). The three first low A searches are the pilot."""
    log("PHASE Q")
    if not DRY and len(lgs()) != Q_LGS: raise RuntimeError(f"phase Q needs {Q_LGS} loadgens, have {len(lgs())}")
    STEP_FIXED.update(procs=Q_PROCS, conns=Q_CONNS // (Q_PROCS * len(lgs())))
    man = {"lscpu": node("lscpu"), "kernel": node("uname -a"), "java": node("java -version 2>&1"),
           "bogomips": node("grep -m1 bogomips /proc/cpuinfo"),
           "siblings": node("cat /sys/devices/system/cpu/cpu*/topology/thread_siblings_list | sort -u"),
           "trees": node("for t in /root/trees/*; do echo $t $(md5sum $t/build/apache-cassandra-*-SNAPSHOT.jar | cut -c1-32); done"),
           "loadgens": {lg: sh(lg, "nproc; md5sum /root/ecs-all.jar | cut -c1-32; grep -m1 bogomips /proc/cpuinfo") for lg in lgs()},
           "connections": Q_CONNS, "procs_per_lg": Q_PROCS}
    if DRY:
        sets = json.loads(os.environ["DRY_SETS"])
    else:
        g = l3_groups(); man["l3_groups"] = g
        hkg = next(x for x in g if 0 in x)
        pts = pick_points([x for x in g if x is not hkg])
        if pts is None: raise RuntimeError(f"layout {g}: no core points")
        sets = {"hk": spec(hkg), "low": spec(pts["low"]), "top": spec(pts["top"])}
    node(f"echo {sets['hk']} > /root/hk && /root/rig/irq.sh {sets['hk']}")
    save(hk=sets["hk"], sets=sets)
    H = {}
    for p in ("low", "top"):
        cl = " ".join(map(str, stats.cpus(sets[p])))
        out = node(f"/root/rig/calib l2 {5 if DRY else 20} {cl}").strip()
        H[p] = float(out.split("ops_per_s=")[1].split()[0])
    man.update(sets=sets, H=H)
    json.dump(man, open(f"{RUN}/manifest.json", "w"), indent=1); record("manifest", **man)
    n_low, n_top = len(stats.cpus(sets["low"])), len(stats.cpus(sets["top"]))
    log(f"sets {sets} H {H}")

    caps, seq = {}, {}
    def search(point, a, est):
        tree, flags = ("head", "seda") if a == "A" else ("branch", "inline")
        seq[(point, a)] = seq.get((point, a), 0) + 1
        i = seq[(point, a)]
        cell = f"Q/{point}/{a}{i}"
        q_arm(cell, tree, flags, est)
        if (point, a, i) == ("low", "A", 1) and not DRY:
            # The node must run Cassandra like the reference node; the calibration kernel alone misled in q1.
            rate = Q_REF_RATE_PER_CPU * n_low
            ref = step("Q/low/ref", f"r{rate}", "R", rate)
            record("q_ref", cpu_us_per_op=ref.get("cpu_us_per_op"), limit=Q_REF_CPU_US, p99=ref.get("p99"))
            if not (ref.get("cpu_us_per_op") or 99) <= Q_REF_CPU_US:
                stop(f"node slower than reference: {ref.get('cpu_us_per_op'):.1f} us/read at {rate} > {Q_REF_CPU_US}")
        c = cliff_search(cell, tree, flags, est, up=None if i == 1 else Q_UP_REPEAT)["capacity"]
        caps[(point, a, i)] = c
        return c

    def stop(why):
        record("q_stop", reason=why); raise StopRule(why)

    below = lambda c: Q_REPEAT_START * c
    set_cpuset(sets["low"])
    est = 20_000 if DRY else Q_START * Q_LOW_EST_PER_CPU * n_low
    a1 = search("low", "A", est)
    if not DRY and not (a1 and a1 / n_low >= Q_BASELINE_MIN_PER_CPU):
        stop(f"baseline low: trunk capacity {a1} on {n_low} vCPU below {Q_BASELINE_MIN_PER_CPU} per vCPU")
    a2 = search("low", "A", below(a1)); a3 = search("low", "A", below(a1))
    pilot = [a1, a2, a3]
    if None in pilot or max(pilot) / min(pilot) > Q_PILOT_SPREAD:
        stop(f"method too noisy: low trunk capacities {pilot} spread > {Q_PILOT_SPREAD}")
    record("q_pilot", caps=pilot, spread=max(pilot) / min(pilot))
    lowA = sum(pilot) / 3
    b1 = search("low", "B", below(lowA)); search("low", "B", below(b1 or lowA))

    set_cpuset(sets["top"])
    est_top = 0.45 * lowA * n_top / n_low
    t1 = search("top", "A", est_top)
    tb = search("top", "B", below(t1 or est_top)); search("top", "B", below(tb or t1 or est_top))
    search("top", "A", below(t1 or est_top))

    set_cpuset(sets["low"])
    search("low", "A", below(lowA))
    v = q_verdict(caps, H, n_low, n_top)
    record("q_verdict", **{k: v[k] for k in v if k != "caps"}, caps={"/".join(map(str, k)): c for k, c in caps.items()})
    log(f"VERDICT (pre-registered rule, computed): {v}")
    log("PHASE Q done")


def hold(ph, limit=3600):
    """Operator pause before a phase, rig kept up: wait while <run>/HOLD_<ph> exists. <run>/STOP, or a hold
    longer than `limit`, fails the phase, so master.sh tears the rig down instead of billing an idle fleet."""
    gate, t0 = f"{RUN}/HOLD_{ph}", time.time()
    if os.path.exists(gate): log(f"HOLD before phase {ph}: remove {gate} to continue, touch {RUN}/STOP to end")
    while os.path.exists(gate):
        if os.path.exists(f"{RUN}/STOP"): raise RuntimeError(f"operator STOP before phase {ph}")
        if time.time() - t0 > limit: raise RuntimeError(f"hold before phase {ph} expired after {limit}s")
        time.sleep(15)


PHASES = {"I": phaseI, "L": phaseL, "M": phaseM, "N": phaseN, "E": phaseE, "Q": phaseQ, "0": phase0, "A": phaseA, "B": phaseB, "C": phaseC, "S": phaseS}

if __name__ == "__main__":
    for ph in sys.argv[2:]:
        try:
            hold(ph)
            PHASE[0] = ph
            lg_rps()
            PHASES[ph]()
            record("phase_done", phase=ph)
        except Exception as e:
            log(f"PHASE {ph} FAILED: {e}\n{traceback.format_exc()}")
            record("phase_failed", phase=ph, error=str(e))
            sys.exit(1)
    log("DRIVE DONE")
