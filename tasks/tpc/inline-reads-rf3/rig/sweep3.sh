#!/bin/bash
# Run FROM THE MAC. RF=3 read sweep over the 3-node rig: fill K partitions at RF=3, optionally flush, then read steps.
# Usage: sweep3.sh <label> <K> "<rates>"   env: CL (LOCAL_ONE|ONE|QUORUM, default LOCAL_ONE), FLUSH=true, PROCS, CONNS,
#        WARM, MEAS, TRIM. Per step: client latency + completed rate (parquet), cluster JVM CPU per read (each node's
#        /proc utime+stime over a window timed by that node ÷ client rate), thread switches per read, inline counters.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
pub(){ awk -v n=$1 '$1==n{sub("public=","",$2);print $2}' "$HERE/hosts.txt"; }
priv(){ awk -v n=$1 '$1==n{sub("private=","",$3);print $3}' "$HERE/hosts.txt"; }
NODES="tpc-c1 tpc-c2 tpc-c3"; LG=$(pub tpc-loadgen); SEED=$(priv tpc-c1)
LABEL=$1; K=$2; RATES=$3
WARM=${WARM:-20}; MEAS=${MEAS:-45}; TRIM=${TRIM:-3}; CONNS=${CONNS:-8}; PROCS=${PROCS:-1}; CL=${CL:-LOCAL_ONE}
THREADS=${THREADS:-16}; P=$((K / THREADS))
O="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ServerAliveInterval=15"
OUT="$HERE/../results/$LABEL"; mkdir -p "$OUT"; S="$OUT/summary.txt"
NT='CASSANDRA_CONF=/root/cassandra/conf /root/cassandra/bin/nodetool'
# Every stress run and node probe is killed on a hard timeout: a stall once held the rig ~65 min while it billed.
STRESS="timeout -k 10 $((WARM + MEAS + 120)) cassandra-easy-stress run KeyValue --host $SEED --no-schema --prometheusport 0 --no-ramp --threads $THREADS -p $P --concurrency 3000 --max-connections $CONNS --queue 2000000 --cl $CL"
# macOS has no timeout(1); SIGALRM survives exec, so this kills a hung ssh after $1 seconds.
tmo(){ perl -e 'alarm shift; exec @ARGV' "$@"; }
on(){ tmo 120 ssh $O root@$(pub $1) "$2"; }
mx(){ on $1 "$NT sjk mxdump -q '$2'" 2>/dev/null | grep '"Count"' | grep -oE '[0-9]+' | head -1; }
ctrs(){ for n in $NODES; do printf "%s[" $n; for m in CqlInlineReads CqlInlineReadNotLocal ShardLocalReadOwnerInline; do printf "%s=%s " $m "$(mx $n "org.apache.cassandra.metrics:type=Client,name=$m")"; done; printf "] "; done; }

scp -q $O "$HERE/pq_stats.py" root@$LG:/root/
for n in $NODES; do scp -q $O "$HERE/win.sh" root@$(pub $n):/root/; done
# The loadgen's private NIC has one RX queue: without RPS one core saturates in softirq and the client, not
# Cassandra, sets the latency (200k p50 7.9 ms → 0.65 ms with RPS). Not persistent across reboots, so set per sweep.
ssh $O root@$LG 'D=$(ip -o -4 addr | awk "/10\.0\.0\./{print \$2}"); echo ffffffff > /sys/class/net/$D/queues/rx-0/rps_cpus; echo 32768 > /sys/class/net/$D/queues/rx-0/rps_flow_cnt; echo 32768 > /proc/sys/net/core/rps_sock_flow_entries; echo "rps $D=$(cat /sys/class/net/$D/queues/rx-0/rps_cpus)"' | tee -a "$S"
echo "== $LABEL CL=$CL K=$K FLUSH=${FLUSH:-false} (P=$P x $THREADS threads, $CONNS conns, $PROCS procs) $(date -u +%FT%TZ)" | tee "$S"
for n in $NODES; do echo "$n: $(on $n "echo cpuset=\$(cat /root/cpuset 2>/dev/null); grep -E '^-Dcassandra\.(tpc\.cql_inline_reads|mutation\.shard_routing)' /root/cassandra/conf/jvm-server.options | paste -sd' ' -")"; done | tee -a "$S"
on tpc-c1 "/root/cassandra/bin/cqlsh $SEED -e 'DROP KEYSPACE IF EXISTS cassandra_easy_stress'"
# Sequence keys write every key (threads × p) in order: full coverage in ~1.5 passes. A long random fill overwrote
# each key ~14× and tripped a flush, so "memtable-resident" reads also merged an SSTable.
# CL ALL at a modest rate: a LOCAL_ONE fill overloaded replicas, which dropped writes (nodes held 275k-450k of 500k).
FILL="${STRESS/--no-schema /}"; FILL="${FILL/--cl $CL/--cl ALL}"
ssh $O root@$LG "$FILL --replication \"{'class':'SimpleStrategy','replication_factor':3}\" --readrate 0 --pg sequence --rate 30000 -d $(( (3 * K) / 60000 + 5 ))s > /root/fill_$LABEL.log 2>&1"
on tpc-c1 "/root/cassandra/bin/cqlsh $SEED -e 'DESCRIBE KEYSPACE cassandra_easy_stress'" | grep -o "'replication_factor': '[0-9]*'" | tee -a "$S"
if [ "${FLUSH:-false}" = true ]; then for n in $NODES; do on $n "$NT flush cassandra_easy_stress"; done; fi
# Save stress + node logs into the result dir: an aborted run once lost its evidence when the rig was torn down.
dump(){ ssh $O root@$LG "tail -50 /root/fill_$LABEL.log; for f in /root/lg_${LABEL}_*.log; do echo == \$f; tail -30 \$f; done" > "$OUT/abort-loadgen.txt" 2>&1
  for n in $NODES; do on $n "tail -150 /root/cassandra/logs/system.log; tail -30 /root/cass-launch.log" > "$OUT/abort-$n.txt" 2>&1; done; }
abort(){ echo "ABORT: $*" | tee -a "$S"; dump; exit 1; }
for n in $NODES; do
  ST=$(on $n "$NT tablestats cassandra_easy_stress.keyvalue" | awk -F: '/Number of partitions/{p=$2+0} /SSTable count:/{s=$2+0} /Memtable data size/{m=$2+0} END{print p+0, s+0, m+0}')
  echo "$n fill: partitions=${ST%% *} sstables_memtable_bytes=${ST#* }" | tee -a "$S"
  [ "${ST%% *}" -ge "$(( K * 98 / 100 ))" ] || abort "$n holds ${ST%% *} of $K partitions after fill"
done

for R in $RATES; do
  EACH=$((R / PROCS))
  ssh $O root@$LG "for i in \$(seq 1 $PROCS); do $STRESS --readrate 1.0 --rate $EACH -d ${WARM}s > /dev/null 2>&1 & done; wait"
  C0=$(ctrs)
  # CPU window: each node samples its own JVM ticks with its own clock, opening after stress start-up + TRIM and
  # closing before the load ends. (Sampling from the Mac via nodetool took ~5 s per probe and skewed the window.)
  A=$(( ${STARTUP:-6} + TRIM )); B=$(( MEAS - TRIM - ${STARTUP:-6} - 2 ))
  for n in $NODES; do on $n "setsid bash /root/win.sh $A $B > /root/win.txt 2>&1 < /dev/null &"; done
  ssh $O root@$LG "(mpstat -P ALL 1 $MEAS > /root/mp.txt 2>&1 &); rm -rf /root/pq_${LABEL}_${R}_* /root/lg_${LABEL}_${R}_*.log; for i in \$(seq 1 $PROCS); do mkdir /root/pq_${LABEL}_${R}_\$i && $STRESS --readrate 1.0 --rate $EACH -d ${MEAS}s --parquet /root/pq_${LABEL}_${R}_\$i > /root/lg_${LABEL}_${R}_\$i.log 2>&1 & done; wait"
  C1=$(ctrs)
  W=$(for n in $NODES; do on $n "cat /root/win.txt" | paste -sd' ' -; done)
  ERR=$(ssh $O root@$LG "for f in /root/lg_${LABEL}_${R}_*.log; do grep -E '^ +[0-9]+ ' \$f | tail -1 | awk '{print \$(NF-1)}'; done | paste -sd+ - | bc")
  LAT=$(ssh $O root@$LG "/root/venv/bin/python -I /root/pq_stats.py '/root/pq_${LABEL}_${R}_*/rawlog.parquet' $TRIM Select && rm -rf /root/pq_${LABEL}_${R}_*")
  RATE=$(echo "$LAT" | grep -oE 'rate=[0-9]+' | cut -d= -f2)
  [ "${RATE:-0}" -gt "$(( R / 2 ))" ] || abort "client completed ${RATE:-0}/s at offered $R — load run failed"
  # Per node: (t1-t0, ticks, ctxsw) → cluster cores and per-read cost at the client-measured rate.
  CPU=$(echo "$W" | awk -v r=$RATE 'NF==6 {dt=$4-$1; c+=($5-$2)/100/dt; x+=($6-$3)/dt; k++} END{if(k!=3) print "BAD_WINDOW nodes=" k; else printf "us_per_read=%.1f cluster_cores=%.2f ctxsw_per_read=%.2f", c*1e6/r, c, x/r}')
  LB=$(ssh $O root@$LG "awk '/Average/ && \$2 ~ /^[0-9]+\$/ {b=100-\$NF; if(b>m)m=b; s+=b; n++} END{printf \"avg=%.0f%% max_core=%.0f%%\", s/n, m}' /root/mp.txt")
  printf "offered=%-7s errors=%-8s ms: %s\n" "$R" "$ERR" "$LAT" | tee -a "$S"
  echo "    jvm_cpu: $CPU   loadgen: $LB" | tee -a "$S"
  echo "    counters_before: $C0" | tee -a "$S"
  echo "    counters_after:  $C1" | tee -a "$S"
done
