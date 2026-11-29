import sys, duckdb
# Per-request parquet from easy-cass-stress --parquet. Drops the first TRIM seconds (fresh client JVM warm-up),
# then reports request latency (CO-corrected: from scheduled start) percentiles in ms + the worst second's p99.
path, trim = sys.argv[1], int(sys.argv[2])
op = sys.argv[3] if len(sys.argv) > 3 else 'Select'
q = f"""with t as (select request_duration_ns d, request_start_time_ms ms from '{path}' where operation = '{op}'),
        b as (select *, (ms - (select min(ms) from t)) // 1000 sec from t),
        k as (select * from b where sec >= {trim})
select (select count(*) from k),
       quantile_cont(d, 0.5)/1e6, quantile_cont(d, 0.99)/1e6, quantile_cont(d, 0.999)/1e6, max(d)/1e6,
       (select max(p) from (select quantile_cont(d, 0.99)/1e6 p from k group by sec)),
       -- completed requests per second over whole seconds (the last, partial second excluded)
       (select count(*) from k where sec < (select max(sec) from k)) / ((select max(sec) from k) - {trim})
from k"""
n, p50, p99, p999, mx, worst, rate = duckdb.sql(q).fetchall()[0]
print(f"n={n} rate={rate:.0f} p50={p50:.2f} p99={p99:.2f} p999={p999:.2f} max={mx:.1f} worst_sec_p99={worst:.1f}")
