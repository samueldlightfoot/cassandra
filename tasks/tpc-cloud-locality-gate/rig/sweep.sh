#!/bin/bash
# Run FROM THE MAC. Fill a memtable-resident dataset of K partitions, then a read-only rate sweep.
# Usage: sweep.sh <label> <K partitions> "<rate1 rate2 ...>"   (env: WARM MEAS CONC THREADS)
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
CASS=$(awk '/^tpc-cass/{sub("public=","",$2);print $2}' "$HERE/hosts.txt")
PRIV=$(awk '/^tpc-cass/{sub("private=","",$3);print $3}' "$HERE/hosts.txt")
LG=$(awk '/^tpc-loadgen/{sub("public=","",$2);print $2}' "$HERE/hosts.txt")
LABEL=$1; K=$2; RATES=$3
WARM=${WARM:-20}; MEAS=${MEAS:-30}; TRIM=${TRIM:-3}; PWIN=$((MEAS - 8)); CONC=${CONC:-3000}; CONNS=${CONNS:-8}; MODE=${MODE:-read}; PROCS=${PROCS:-1};
if [ "$MODE" = write ]; then RR=0; CNT="Local write count"; OP=Mutation; else RR=1.0; CNT="Local read count"; OP=Select; fi
THREADS=${THREADS:-16}; P=$((K / THREADS))
O="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ServerAliveInterval=15"
OUT="$HERE/../results/$LABEL"; mkdir -p "$OUT"; S="$OUT/summary.txt"
NT='CASSANDRA_CONF=/root/cassandra/conf /root/cassandra/bin/nodetool'
STRESS="cassandra-easy-stress run KeyValue --host $PRIV --no-schema --prometheusport 0 --no-ramp --threads $THREADS -p $P --concurrency $CONC --max-connections $CONNS --queue 2000000"
mx(){ ssh $O root@$CASS "$NT sjk mxdump -q 'org.apache.cassandra.metrics:type=Client,name=$1'" 2>/dev/null | grep '"Count"' | grep -oE '[0-9]+' | head -1; }
# Memtable lock contention (the TPC write mechanism) and per-shard completed tasks (skew check).
memc(){ ssh $O root@$CASS "$NT sjk mxdump -q 'org.apache.cassandra.metrics:type=TrieMemtable,*' 2>/dev/null" | python3 -I -c 'import json,sys,re,collections
d=json.load(sys.stdin); t=collections.Counter()
for b in d.get("beans",[]):
    m=re.search(r"name=([^,]+)", b.get("name",""))
    if m and "puts" in m.group(1) and "Count" in b: t[m.group(1).replace(" ","_")]+=b["Count"]
print(" ".join(f"{k}={v}" for k,v in sorted(t.items())))' 2>/dev/null; }
shards(){ ssh $O root@$CASS "$NT tpstats" | awk '/^Shard-/ {printf "%s:%s ", $1, $4}'; }
routing(){ for n in CqlIngressRouted CqlInlineReads CqlIngressReadRouted ShardLocalReadOwnerInline ShardLocalReadRouted; do printf "%s=%s " $n "$(mx $n)"; done; }
# Cassandra JVM utime+stime in clock ticks (USER_HZ=100): exact CPU time, no sampling, no PMU.
jvmticks(){ ssh $O root@$CASS 'P=$(for p in $(pgrep -x java); do grep -q CassandraDaemon /proc/$p/cmdline && echo $p; done); awk "{print \$14+\$15}" /proc/$P/stat'; }
cstat(){ ssh $O root@$CASS "$NT tablestats cassandra_easy_stress.keyvalue" | grep -E "$1" | grep -oE '[0-9]+' | head -1; }

scp -q $O "$HERE/pq_stats.py" root@$LG:/root/
echo "== $LABEL MODE=$MODE K=$K (P=$P x $THREADS threads, $CONNS connections, $PROCS procs) $(date -u +%FT%TZ)" | tee "$S"
ssh $O root@$CASS "echo cpuset=\$(cat /root/cpuset 2>/dev/null) irqbalance=\$(systemctl is-active irqbalance); $NT info | grep -E 'Heap|Native'; grep -E '^-Dcassandra\.(mutation|tpc|memtable)' /root/cassandra/conf/jvm-server.options; grep -E '^concurrent_writes:' /root/cassandra/conf/cassandra.yaml" | tee -a "$S"
# RF=1: ingress read routing only takes reads this node can serve alone (the stress default keyspace is RF=3).
ssh $O root@$CASS "/root/cassandra/bin/cqlsh $PRIV -e 'DROP KEYSPACE IF EXISTS cassandra_easy_stress'"
ssh $O root@$LG "${STRESS/--no-schema /} --replication \"{'class':'SimpleStrategy','replication_factor':1}\" --readrate 0 --rate 150000 -d $(( (5 * K) / 60000 + 10 ))s > /root/fill_$LABEL.log 2>&1"
ssh $O root@$CASS "/root/cassandra/bin/cqlsh $PRIV -e 'DESCRIBE KEYSPACE cassandra_easy_stress'" | grep -o "'replication_factor': '[0-9]*'" | tee -a "$S"
# DURABLE=false: skip the commitlog for the measured writes (isolates commitlog contention from memtable contention).
if [ "${DURABLE:-true}" = false ]; then
  ssh $O root@$CASS "/root/cassandra/bin/cqlsh $PRIV -e 'ALTER KEYSPACE cassandra_easy_stress WITH durable_writes = false'"
fi
ssh $O root@$CASS "/root/cassandra/bin/cqlsh $PRIV -e 'DESCRIBE KEYSPACE cassandra_easy_stress'" | grep -oE "durable_writes = [a-z]+" | tee -a "$S"
echo "fill: partitions~$(cstat 'Number of partitions') memtable_bytes=$(cstat 'Memtable data size') sstables=$(cstat 'SSTable count')" | tee -a "$S"

for R in $RATES; do
  # PROCS>1 splits the step across stress processes: one write process saturates near 150k (reads ~300k).
  EACH=$((R / PROCS))
  ssh $O root@$LG "for i in \$(seq 1 $PROCS); do $STRESS --readrate $RR --rate $EACH -d ${WARM}s > /dev/null 2>&1 & done; wait"
  ssh $O root@$CASS "pidof mpstat >/dev/null && pkill -x mpstat; P=\$(for p in \$(pgrep -x java); do grep -q CassandraDaemon /proc/\$p/cmdline && echo \$p; done); (mpstat -P ALL 1 $MEAS > /root/mp.txt 2>&1 &); (pidstat -u -p \$P 1 $MEAS > /root/pid.txt 2>&1 &)"
  ssh $O root@$LG "(mpstat 1 $MEAS > /root/mp.txt 2>&1 &)"
  # System-wide, not -p: per-process counting cost Cassandra ~25% extra CPU (counter save/restore on every
  # thread switch); -a costs ~3%. The box runs only Cassandra. Window sits inside the load: starts 3s in.
  ssh $O root@$CASS "(sleep 3; perf stat -x, -a -e cycles,instructions,context-switches,ls_dmnd_fills_from_sys.lcl_l2,ls_dmnd_fills_from_sys.int_cache,ls_dmnd_fills_from_sys.ext_cache_local,ls_dmnd_fills_from_sys.mem_io_local -o /root/perf.txt -- sleep $PWIN >/dev/null 2>&1) </dev/null >/dev/null 2>&1 &"
  ssh $O root@$CASS "grep -E 'virtio|CPU' /proc/interrupts" > "$OUT/irq_before_$R.txt"
  MC0=$(memc); RT0=$(routing); RC0=$(cstat "$CNT")
  JT0=$(jvmticks); T0=$(date +%s)
  ssh $O root@$LG "rm -rf /root/pq_${LABEL}_${R}_* /root/lg_${LABEL}_${R}_*.log; for i in \$(seq 1 $PROCS); do mkdir /root/pq_${LABEL}_${R}_\$i && $STRESS --readrate $RR --rate $EACH -d ${MEAS}s --parquet /root/pq_${LABEL}_${R}_\$i > /root/lg_${LABEL}_${R}_\$i.log 2>&1 & done; wait"
  JT1=$(jvmticks); T1=$(date +%s)
  RC1=$(cstat "$CNT")
  ssh $O root@$CASS "grep -E 'virtio|CPU' /proc/interrupts" > "$OUT/irq_after_$R.txt"
  [ "$(( RC1 - RC0 ))" -gt "$(( R * MEAS / 2 ))" ] || { echo "ABORT: only $(( RC1 - RC0 )) reads at offered $R — load run failed" | tee -a "$S"; exit 1; }
  sleep 2
  # Busy over Cassandra's own CPUs (/root/cpuset range, else all): pidstat under-reported a confined JVM
  # (2.6 "cores" while its 6 CPUs were 97% busy).
  CB=$(ssh $O root@$CASS "R=\$(cat /root/cpuset 2>/dev/null); LO=\${R%-*}; HI=\${R#*-}; awk -v lo=\${LO:-0} -v hi=\${HI:-9999} '/Average/ && \$2 ~ /^[0-9]+\$/ && \$2>=lo && \$2<=hi {s+=100-\$NF; n++} END{printf \"%.1f %d\", s/n, n}' /root/mp.txt")
  PERF=$(ssh $O root@$CASS "cat /root/perf.txt" | awk -F, -v n=$(( (RC1 - RC0) * PWIN / MEAS )) '$3 ~ /cycles|instructions|context-switches|fills/ {e=$3; sub(/ls_dmnd_fills_from_sys\./,"",e); printf "%s=%.0f ", e, $1/n}')
  LB=$(ssh $O root@$LG "awk '/all/ && !/Average/ && \$NF ~ /^[0-9.]+\$/ {s+=100-\$NF;n++} END{printf \"%.1f\", s/n}' /root/mp.txt")
  ERR=$(ssh $O root@$LG "for f in /root/lg_${LABEL}_${R}_*.log; do grep -E '^ +[0-9]+ ' \$f | tail -1 | awk '{print \$(NF-1)}'; done | paste -sd+ - | bc")
  LAT=$(ssh $O root@$LG "/root/venv/bin/python -I /root/pq_stats.py '/root/pq_${LABEL}_${R}_*/rawlog.parquet' $TRIM $OP && rm -rf /root/pq_${LABEL}_${R}_*")
  # cass_cpus_busy is diluted (mpstat window opens ~10 s before load); use jvm_cpu for CPU decisions.
  printf "offered=%-7s delivered=%-7s cass_cpus_busy%%=%-5s n_cpus=%-3s lg_busy%%=%-5s errors=%-8s ms: %s\n" \
    "$R" "$(( (RC1 - RC0) / MEAS ))" $CB "$LB" "$ERR" "$LAT" | tee -a "$S"
  echo "    per_read: $PERF" | tee -a "$S"
  echo "    jvm_cpu: $(awk -v t=$((JT1 - JT0)) -v n=$((RC1 - RC0)) -v m=$((T1 - T0)) 'BEGIN{printf "us_per_read=%.1f cores=%.2f", t*1e4/n, t/100/m}')" | tee -a "$S"
  ssh $O root@$CASS "cat /root/mp.txt" > "$OUT/mpstat_$R.txt"
  echo "    server_read_us: $(ssh $O root@$CASS "$NT proxyhistograms" | awk '/^(50%|99%|Max) /{printf "%s=%s ", $1, $2}')" | tee -a "$S"
  echo "    memtable_before: $MC0" | tee -a "$S"
  echo "    memtable_after:  $(memc)" | tee -a "$S"
  echo "    shard_completed: $(shards)" | tee -a "$S"
  echo "    routing_before: $RT0" | tee -a "$S"
  echo "    routing_after:  $(routing)" | tee -a "$S"
done

if [ -n "${CAP:-}" ]; then
  TOT=${CAP%%:*}; N=${CAP##*:}; EACH=$((TOT / N))
  ssh $O root@$LG "$STRESS --readrate $RR --rate $EACH -d ${WARM}s > /dev/null 2>&1"
  ssh $O root@$CASS "(mpstat -P ALL 1 $MEAS > /root/mp.txt 2>&1 &)"
  JT0=$(jvmticks); RC0=$(cstat "$CNT")
  ssh $O root@$LG "for i in \$(seq 1 $N); do $STRESS --readrate $RR --rate $EACH -d ${MEAS}s > /root/cap_\$i.log 2>&1 & done; wait"
  RC1=$(cstat "$CNT"); JT1=$(jvmticks); sleep 2
  CB=$(ssh $O root@$CASS "R=\$(cat /root/cpuset 2>/dev/null); LO=\${R%-*}; HI=\${R#*-}; awk -v lo=\${LO:-0} -v hi=\${HI:-9999} '/Average/ && \$2 ~ /^[0-9]+\$/ && \$2>=lo && \$2<=hi {s+=100-\$NF; n++} END{printf \"%.1f\", s/n}' /root/mp.txt")
  ERR=$(ssh $O root@$LG "for f in /root/cap_*.log; do grep -E '^ +[0-9]+ ' \$f | tail -1 | awk '{print \$(NF-1)}'; done | paste -sd+ - | bc")
  ssh $O root@$CASS "cat /root/mp.txt" > "$OUT/mpstat_cap.txt"
  echo "capacity: offered=$TOT ($N x $EACH) delivered=$(( (RC1 - RC0) / MEAS )) cass_cpus_busy%=$CB client_errors=$ERR $(awk -v t=$((JT1 - JT0)) -v n=$((RC1 - RC0)) -v m=$MEAS 'BEGIN{printf "us_per_read=%.1f cores=%.2f", t*1e4/n, t/100/m}')" | tee -a "$S"
fi
