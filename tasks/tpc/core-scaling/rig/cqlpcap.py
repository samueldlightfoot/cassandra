"""CQL request -> response time on the wire, from a pcap taken at either end of native-protocol connections.

Taken on the server: request arrival to response departure at its NIC (server residence, socket queues included).
Taken on a client: request departure to response arrival at its NIC (wire RTT). Same calculation, either side.

Each TCP direction is reassembled; protocol v5 frames are found by their header CRC24 (a capture starts mid-stream),
and the CQL envelopes inside self-contained frames are matched by connection + stream id. A frame's time is the time
of the packet carrying its last byte: the receiver cannot decode it earlier. v4 (unframed) streams are parsed too.

Usage: cqlpcap.py <file.pcap> [port]   -> JSON summary on stdout
"""
import json, struct, sys

CQL_PORT = 9042
REQUEST_OPS = {0x07, 0x0A, 0x0D}          # QUERY, EXECUTE, BATCH
RESPONSE_OPS = {0x00, 0x08}               # ERROR, RESULT


def crc24(v, n):
    """org.apache.cassandra.utils.Crc.crc24 (the v5 frame header checksum)."""
    crc = 0x875060
    while n:
        n -= 1
        crc ^= (v & 0xFF) << 16
        v >>= 8
        for _ in range(8):
            crc <<= 1
            if crc & 0x1000000:
                crc ^= 0x1974F0B
    return crc & 0xFFFFFF


def packets(path):
    with open(path, "rb") as f:
        g = f.read(24)
        magic = g[:4]
        if magic in (b"\xd4\xc3\xb2\xa1", b"\x4d\x3c\xb2\xa1"): e = "<"
        elif magic in (b"\xa1\xb2\xc3\xd4", b"\xa1\xb2\x3c\x4d"): e = ">"
        else: raise ValueError(f"{path}: not a pcap file")
        frac = 1e-9 if magic in (b"\x4d\x3c\xb2\xa1", b"\xa1\xb2\x3c\x4d") else 1e-6
        link = struct.unpack(e + "I", g[20:24])[0]
        while True:
            h = f.read(16)
            if len(h) < 16: return
            sec, sub, incl, _ = struct.unpack(e + "IIII", h)
            yield sec + sub * frac, link, f.read(incl)


def tcp(link, d):
    """-> (src, sport, dst, dport, seq, payload) for an IPv4 TCP packet, else None."""
    if link == 1:                                   # Ethernet
        off, et = 14, struct.unpack(">H", d[12:14])[0]
        while et in (0x8100, 0x88A8):
            et = struct.unpack(">H", d[off + 2:off + 4])[0]; off += 4
    elif link == 113:                               # Linux cooked v1
        off, et = 16, struct.unpack(">H", d[14:16])[0]
    elif link == 276:                               # Linux cooked v2
        off, et = 20, struct.unpack(">H", d[0:2])[0]
    elif link == 101:                               # raw IP
        off, et = 0, 0x0800
    else:
        return None
    if et != 0x0800 or len(d) < off + 20 or d[off + 9] != 6: return None
    ihl = (d[off] & 0x0F) * 4
    total = struct.unpack(">H", d[off + 2:off + 4])[0]
    end = off + total if total else len(d)          # TSO captures may carry 0
    src, dst = d[off + 12:off + 16], d[off + 16:off + 20]
    t = off + ihl
    sport, dport, seq = struct.unpack(">HHI", d[t:t + 8])
    doff = (d[t + 12] >> 4) * 4
    return (".".join(map(str, src)), sport, ".".join(map(str, dst)), dport, seq, d[t + doff:min(end, len(d))])


class Stream:
    """One TCP direction: contiguous bytes since the last gap, with the capture time of every byte range."""
    def __init__(self):
        self.buf, self.marks, self.next, self.gaps = bytearray(), [], None, 0

    def add(self, ts, seq, data):
        if not data: return
        if self.next is None: self.next = seq
        d = (seq - self.next + 2**31) % 2**32 - 2**31   # signed distance, wraps
        if d > 0:                                       # lost bytes: everything before is unusable
            self.gaps += 1; yield from self.flush(); self.next = seq; d = 0
        if -d >= len(data): return                      # retransmission
        data = data[-d:] if d < 0 else data
        self.buf += data; self.next = (self.next + len(data)) % 2**32
        self.marks.append((len(self.buf), ts))

    def flush(self):
        yield bytes(self.buf), list(self.marks)
        self.buf, self.marks = bytearray(), []


def time_at(marks, end):
    """Capture time of the packet that carried byte offset end-1."""
    lo, hi = 0, len(marks) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if marks[mid][0] >= end: hi = mid
        else: lo = mid + 1
    return marks[lo][1]


def v5_header(buf, o):
    if o + 6 > len(buf): return None
    h = buf[o] | buf[o + 1] << 8 | buf[o + 2] << 16
    c = buf[o + 3] | buf[o + 4] << 8 | buf[o + 5] << 16
    return (h & 0x1FFFF, bool(h >> 17 & 1)) if crc24(h, 3) == c else None


def envelopes_v5(buf, marks):
    """[(time, stream, opcode)] for every envelope in self-contained frames; None if no v5 framing is found."""
    o, found = 0, False
    while o < min(len(buf), 1 << 17) and not found:     # sync: a valid header followed by another (or the end)
        h = v5_header(buf, o)
        if h:
            nxt = o + 6 + h[0] + 4
            found = nxt >= len(buf) or v5_header(buf, nxt) is not None
        if not found: o += 1
    if not found: return None
    out = []
    while True:
        h = v5_header(buf, o)
        if not h: break
        n, self_contained = h
        end = o + 6 + n + 4
        if end > len(buf): break
        if self_contained:
            t, p, pl = time_at(marks, end), 0, buf[o + 6:o + 6 + n]
            while p + 9 <= n:
                stream, op, ln = struct.unpack(">hBI", pl[p + 2:p + 9])
                out.append((t, stream, op)); p += 9 + ln
        o = end
    return out


def envelopes_v4(buf, marks):
    o = 0
    def ok(o):
        return o + 9 <= len(buf) and buf[o] & 0x7F in (3, 4) and buf[o + 4] <= 0x10 and struct.unpack(">I", buf[o + 5:o + 9])[0] < 1 << 24
    while o < min(len(buf), 1 << 16) and not (ok(o) and ok(o + 9 + struct.unpack(">I", buf[o + 5:o + 9])[0])): o += 1
    out = []
    while ok(o):
        stream, op, ln = struct.unpack(">hBI", buf[o + 2:o + 9])
        end = o + 9 + ln
        if end > len(buf): break
        out.append((time_at(marks, end), stream, op)); o = end
    return out


def analyse(path, port=CQL_PORT, raw=False):
    flows, segs = {}, {"req": [], "resp": []}
    for ts, link, d in packets(path):
        p = tcp(link, d)
        if not p: continue
        src, sport, dst, dport, seq, data = p
        key = (src, sport, dst, dport)
        flows.setdefault(key, [Stream(), []])
        st, chunks = flows[key]
        for c in st.add(ts, seq, data): chunks.append(c)
        if data: segs["req" if dport == port else "resp"].append(len(data))
    lat, conns, version, gaps = [], 0, set(), 0
    by_conn = {}
    for (src, sport, dst, dport), (st, chunks) in flows.items():
        chunks = chunks + list(st.flush()); gaps += st.gaps
        evs = []
        for buf, marks in chunks:
            if not buf: continue
            e = envelopes_v5(buf, marks)
            if e is None:
                e = envelopes_v4(buf, marks); version.add(4) if e else None
            else:
                version.add(5)
            evs += e
        client = (dst, dport) if sport == port else (src, sport)
        by_conn.setdefault(client, {"req": [], "resp": []})["resp" if sport == port else "req"] += evs
    for client, ev in by_conn.items():
        pending = {}
        for t, s, op in sorted(ev["req"]):
            if op in REQUEST_OPS: pending.setdefault(s, []).append(t)
        matched = 0
        for t, s, op in sorted(ev["resp"]):
            q = pending.get(s)
            if op in RESPONSE_OPS and q and q[0] <= t:
                lat.append((t - q.pop(0)) * 1000); matched += 1
        conns += matched > 0
    lat.sort()
    if raw: return lat, {"connections": conns, "protocol": sorted(version), "stream_gaps": gaps}
    q = lambda f: round(lat[min(len(lat) - 1, int(f * len(lat)))], 4) if lat else None
    mean = lambda xs: round(sum(xs) / len(xs), 1) if xs else None
    return {"pairs": len(lat), "connections": conns, "protocol": sorted(version), "stream_gaps": gaps,
            "p50_ms": q(.5), "p90_ms": q(.9), "p99_ms": q(.99), "p999_ms": q(.999), "max_ms": q(1.0),
            "req_bytes_per_segment": mean(segs["req"]), "resp_bytes_per_segment": mean(segs["resp"])}


if __name__ == "__main__":
    print(json.dumps(analyse(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else CQL_PORT)))
