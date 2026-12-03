"""One-way packet delay per direction between the node and each loadgen, from headers-only captures taken at the same
time on every host (drive.py hcap). A TCP byte range is timed where its sender's capture saw it leave and where the
receiver's capture saw it arrive; TSO/GRO change packet boundaries, so a received packet is matched to the sent
packet that carried its last byte.

The hosts' clocks differ by an unknown offset, so delays are reported offset-free:
  - per direction, delay above that direction's own floor (0.1th percentile): queueing on the way;
  - floor_sum_ms: both directions' floors added, the offset cancels: a constant shift neither excess shows.

Usage: owd.py <step dir containing hcap/<host>/hcap.pcap> [port]  -> JSON on stdout
"""
import bisect, glob, json, os, re, struct, sys

from cqlpcap import packets

NODE = "tpc-cass"


def headers(path):
    """-> [(t, src, sport, dst, dport, seq, payload length)] for IPv4 TCP packets with payload."""
    out = []
    for ts, link, d in packets(path):
        if link == 1:
            off, et = 14, struct.unpack(">H", d[12:14])[0]
        elif link == 113:
            off, et = 16, struct.unpack(">H", d[14:16])[0]
        elif link == 276:
            off, et = 20, struct.unpack(">H", d[0:2])[0]
        else:
            continue
        if et != 0x0800 or len(d) < off + 34 or d[off + 9] != 6: continue
        ihl = (d[off] & 0x0F) * 4
        total = struct.unpack(">H", d[off + 2:off + 4])[0]
        t = off + ihl
        if len(d) < t + 13 or not total: continue
        sport, dport, seq = struct.unpack(">HHI", d[t:t + 8])
        n = total - ihl - (d[t + 12] >> 4) * 4
        if n > 0:
            out.append((ts, bytes(d[off + 12:off + 16]), sport, bytes(d[off + 16:off + 20]), dport, seq, n))
    return out


def q(xs, f):
    return xs[min(len(xs) - 1, int(f * len(xs)))] if xs else None


def stats(xs):
    xs = sorted(xs)
    fl = q(xs, 0.001)
    ex = [x - fl for x in xs]
    r = lambda v: round(v * 1000, 4) if v is not None else None
    return {"n": len(xs), "floor_raw_ms": r(fl), "excess_p50_ms": r(q(ex, .5)), "excess_p90_ms": r(q(ex, .9)),
            "excess_p99_ms": r(q(ex, .99))}, ex


def analyse(step_dir, port=9042):
    caps = {os.path.basename(os.path.dirname(p)): headers(p) for p in glob.glob(f"{step_dir}/hcap/*/hcap.pcap")}
    if NODE not in caps: raise SystemExit(f"{step_dir}: no node capture")
    # Each host wrote the address it sends from (hcap.ip).
    ip = {h: bytes(map(int, open(f"{step_dir}/hcap/{h}/hcap.ip").read().split(".")[:4])) for h in caps}
    host_of = {v: k for k, v in ip.items()}
    # Sent packets per flow at the sender's capture: (unwrapped end seq, length, time), earliest copy of each range.
    sent, recv = {}, {}
    for h, pk in caps.items():
        for t, s, sp, d, dp, seq, n in pk:
            if port not in (sp, dp) or s not in host_of or d not in host_of: continue
            f = (s, sp, d, dp)
            if s == ip[h]: sent.setdefault(f, []).append((seq, n, t))
            elif d == ip[h]: recv.setdefault(f, []).append((seq, n, t))
    per = {}
    for f, rs in recv.items():
        ss = sent.get(f)
        if not ss: continue
        base = (ss[0][0] - (1 << 30)) % (1 << 32)
        un = lambda seq: (seq - base) % (1 << 32)
        first = {}
        for seq, n, t in ss:
            e = un(seq) + n
            if e not in first or t < first[e][1]: first[e] = (n, t)
        ends = sorted(first)
        lg = host_of[f[0]] if host_of[f[0]] != NODE else host_of[f[2]]
        direction = "to_node" if host_of[f[2]] == NODE else "from_node"
        out = per.setdefault((lg, direction), [])
        for seq, n, t in rs:
            e = un(seq) + n
            i = bisect.bisect_left(ends, e)
            if i == len(ends): continue
            se = ends[i]; sn, st = first[se]
            if se - sn < e:                         # the sent packet holds byte e-1
                out.append(t - st)
    res = {"pairs": {}, "drops": {}, "segs": {}}
    pooled = {"to_node": [], "from_node": []}
    floors = {}
    for (lg, direction), xs in sorted(per.items()):
        if not xs: continue
        st, ex = stats(xs)
        res["pairs"][f"{lg}/{direction}"] = st
        pooled[direction] += ex
        floors.setdefault(lg, {})[direction] = st["floor_raw_ms"]
    res["floor_sum_ms"] = {lg: round(v["to_node"] + v["from_node"], 4) for lg, v in floors.items() if len(v) == 2}
    for direction, ex in pooled.items():
        ex.sort()
        res[direction] = {"n": len(ex), **{f"excess_{k}_ms": round(q(ex, f) * 1000, 4) if ex else None
                                           for k, f in (("p50", .5), ("p90", .9), ("p99", .99))}}
    for h in caps:
        log = open(f"{step_dir}/hcap/{h}/hcap.log").read() if os.path.exists(f"{step_dir}/hcap/{h}/hcap.log") else ""
        m = re.search(r"(\d+) packets captured.*?(\d+) packets dropped by kernel", log, re.S)
        res["drops"][h] = {"captured": int(m.group(1)), "dropped": int(m.group(2))} if m else log[-200:]
        ns = f"{step_dir}/hcap/{h}/hcap.nstat"
        if os.path.exists(ns):
            res["segs"][h] = {l.split()[0]: int(l.split()[1]) for l in open(ns) if l.startswith("Tcp")}
    return res


if __name__ == "__main__":
    print(json.dumps(analyse(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 9042), indent=1))
