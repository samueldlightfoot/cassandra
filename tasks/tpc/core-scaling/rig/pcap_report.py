"""Offline: per step of a run, request->response time on the wire at the server (node/cap.pcap: server residence)
and at the clients (lg*/<tag>.pcap: wire RTT), beside the client-measured latency. Usage: pcap_report.py <run dir>"""
import glob, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cqlpcap

def pct(l, f): return round(l[min(len(l) - 1, int(f * len(l)))], 3) if l else None

out = {}
for sj in sorted(glob.glob(f"{sys.argv[1]}/**/summary.json", recursive=True)):
    d = os.path.dirname(sj); s = json.load(open(sj))
    row = {"client_p50": s.get("p50"), "client_p99": s.get("p99")}
    for side, paths in (("server", glob.glob(f"{d}/node/cap.pcap")), ("wire", glob.glob(f"{d}/lg*/*.pcap"))):
        lat, info = [], {"connections": 0, "stream_gaps": 0, "protocol": set()}
        for p in paths:
            l, i = cqlpcap.analyse(p, raw=True); lat += l
            info["connections"] += i["connections"]; info["stream_gaps"] += i["stream_gaps"]; info["protocol"] |= set(i["protocol"])
        lat.sort()
        row[side] = {"n": len(lat), "p50": pct(lat, .5), "p90": pct(lat, .9), "p99": pct(lat, .99),
                     "connections": info["connections"], "gaps": info["stream_gaps"], "protocol": sorted(info["protocol"])}
    out[os.path.relpath(d, sys.argv[1])] = row
    print(os.path.relpath(d, sys.argv[1]), json.dumps(row))
json.dump(out, open(f"{sys.argv[1]}/pcap_report.json", "w"), indent=1)
