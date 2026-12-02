# Runs ON a loadgen. Reduce one stress process's HdrHistogram interval log (--hdr-log) to the step JSON stats.py
# reads: a mergeable 1% log histogram of request latency (CO-corrected) over the measured window, failures, and
# completions per second. Lossless: every successful request is in an interval histogram.
# Usage: hlog_reduce.py <file.hlog> <reads|writes> <settle s> <dur s> <out.json>
import sys, json, math, base64
from hdrh.histogram import HdrHistogram
from hdrh.codec import HdrHistogramEncoder


def decode(payload):
    """hdrh sizes the counts array from the header's highest trackable value, which can be a few slots short of what
    Java's auto-resizing histogram encodes ("Destination array overrun"). A slot's value depends only on the lowest
    value and precision, not on the array length, so decoding into a larger array is exact."""
    try:
        return HdrHistogram.decode(payload)
    except IndexError:
        for grow in (4, 64, 1024):
            try:
                hp = HdrHistogramEncoder.decode(payload, True)
                p = hp.payload
                return HdrHistogram(p.lowest_trackable_value, p.highest_trackable_value * grow, p.significant_figures, hdr_payload=hp)
            except IndexError:
                pass
        raise
path, tag, settle, dur, out = sys.argv[1], sys.argv[2], float(sys.argv[3]), float(sys.argv[4]), sys.argv[5]
L = math.log(1.01)
ivals, fails = [], {}
for line in open(path):
    if line.startswith("Tag="):
        t, start, length, _max, payload = line.strip().split(",", 4)
        if t[4:] == tag:
            ivals.append((float(start) * 1000, float(length) * 1000, payload))
    elif line.startswith("#failures"):
        _, end_ms, r, w = line.split()
        fails[int(end_ms)] = int((r if tag == "reads" else w).split("=")[1])
# t0 = start of the first interval with any completed request (client start-up and connect excluded)
counts = [(s, n, decode(p)) for s, n, p in ivals]
first = next((s for s, n, h in counts if h.get_total_count() > 0), None)
if first is None:
    raise SystemExit(f"{path}: no {tag} recorded")
lo, hi = first + settle * 1000, first + dur * 1000
hist, per_s, failed = {}, [], 0
for s, n, h in counts:
    k = int(round((s - first) / 1000))
    per_s.append([k, h.get_total_count()])
    if s >= lo - 1 and s + n <= hi + 1:
        for it in h.get_recorded_iterator():
            b = int(math.log(max(it.value_iterated_to, 1)) / L)
            hist[b] = hist.get(b, 0) + it.count_at_value_iterated_to
failed = sum(v for e, v in fails.items() if lo <= e <= hi + 1)
json.dump({"t0_ms": first, "settle": settle, "dur": dur, "op": tag, "hist": sorted(hist.items()),
           "service_hist": [], "failures": {"total": failed} if failed else {},
           "completed_per_s": per_s, "intervals_in_window": sum(1 for s, n, h in counts if s >= lo - 1 and s + n <= hi + 1)},
          open(out, "w"))
