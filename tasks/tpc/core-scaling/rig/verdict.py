#!/usr/bin/env python3
"""Ledger -> the pre-registered verdict (core-scaling/task_plan.md, frozen 2026-11-29). Written before any data.

Usage: verdict.py <run dir> [<second-instance run dir>]
Prints S(N), H(N), E(N), G(N) per workload and the verdict region. Reads only ledger.jsonl and manifest.json.
"""
import json, sys

def ledger(run):
    return [json.loads(l) for l in open(f"{run}/ledger.jsonl")]

def caps(rows):
    return {r["cell"]: r for r in rows if r["kind"] == "capacity"}

def H(run, point):
    h = json.load(open(f"{run}/manifest.json"))["H"][point]["l2"]
    return float(h.split("ops_per_s=")[1].split()[0])

def ncpu(run, point):
    from stats import cpus
    return len(cpus(json.load(open(f"{run}/manifest.json"))["sets"][point]))

def S(c, point, mode, rnd=None):
    """Best non-TPC capacity at a point: trunk HEAD default/grid confirms, merge-base, branch with flags off.
    With rnd, only that round's branch-off arm counts (a verdict must hold in each round)."""
    seda = f"B/{point}/{mode}/seda-r{rnd}" if rnd else f"B/{point}/{mode}/seda"
    keys = [k for k in c if k.startswith((f"A/{point}/{mode}/", seda, f"B/{point}/{mode}/base"))
            and "/grid" not in k]
    vals = [c[k]["capacity"] for k in keys if c[k].get("capacity")]
    return (max(vals), keys) if vals else (None, keys)

def TPC(c, point, mode, rnd):
    r = c.get(f"B/{point}/{mode}/tpc-r{rnd}")
    return r and r.get("capacity")

def region(E, G_low, G_top):
    out = []
    if E is None: return ["no data"]
    if E <= 0.80: out.append("SEDA limits scaling on this path")
    elif E >= 0.90: out.append("SEDA does not limit scaling")
    else: out.append("Inconclusive (E in 0.80-0.90)")
    if G_top is None or G_low is None: return out + ["TPC: no data"]
    ratio = G_top / G_low
    if E <= 0.80 and G_top >= 1.15 and ratio >= 1.10: out.append("TPC removes the limit")
    elif G_low >= 1.10 and G_top >= 1.10 and ratio < 1.10: out.append("Constant gain, not scaling (handoff removal)")
    elif G_top < 1.05: out.append("No gain")
    else: out.append("TPC: Inconclusive")
    return out

def analyse(run):
    rows = ledger(run); c = caps(rows); res = {}
    for mode in ("R", "W"):
        nl, nt = ncpu(run, "low"), ncpu(run, "top")
        hr = H(run, "top") / H(run, "low")
        sl, _ = S(c, "low", mode); st, _ = S(c, "top", mode)
        per_round = []
        for rnd in (1, 2):
            a, _ = S(c, "low", mode, rnd); b, _ = S(c, "top", mode, rnd)
            E = (b / a) / (nt / nl) / hr if a and b else None
            tl, tt = TPC(c, "low", mode, rnd), TPC(c, "top", mode, rnd)
            per_round.append({"round": rnd, "S_low": a, "S_top": b, "E_top": E,
                              "G_low": tl / a if tl and a else None, "G_top": tt / b if tt and b else None})
        res[mode] = {"S_low": sl, "S_top": st, "E_top": (st / sl) / (nt / nl) / hr if sl and st else None,
                     "rounds": per_round, "regions": [region(r["E_top"], r["G_low"], r["G_top"]) for r in per_round]}
    return res

if __name__ == "__main__":
    a = analyse(sys.argv[1])
    b = analyse(sys.argv[2]) if len(sys.argv) > 2 else None
    for mode in ("R", "W"):
        print(f"== {mode}: S(low)={a[mode]['S_low']} S(top)={a[mode]['S_top']} E(top)={a[mode]['E_top']}")
        for r, reg in zip(a[mode]["rounds"], a[mode]["regions"]):
            print(f"   round {r['round']}: E(top)={r['E_top']} G(low)={r['G_low']} G(top)={r['G_top']} -> {reg}")
        if b:
            print(f"   second instance E(top)={b[mode]['E_top']} regions={b[mode]['regions']}")
        # A verdict needs both rounds (and both instances for a positive) to land in the same region.
        regs = {tuple(r) for r in a[mode]["regions"]} | ({tuple(r) for r in b[mode]["regions"]} if b else set())
        positive = any("limits" in x or "removes" in x for r in regs for x in r)
        if len(regs) == 1 and (not positive or b):
            print(f"   VERDICT {mode}: {list(regs)[0]}")
        else:
            print(f"   VERDICT {mode}: not settled ({'needs second instance' if positive and not b else 'rounds disagree'})")
