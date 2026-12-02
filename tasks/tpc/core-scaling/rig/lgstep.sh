#!/bin/bash
# Runs ON a loadgen. One measured step: P stress processes at a fixed offered rate each, for DUR s (the first
# SETTLE s are settle time, not measured). Leaves out/<tag>_<i>.json (histogram + per-second completions, reduced
# from a lossless per-second HdrHistogram interval log), out/<tag>_<i>.hlog, out/<tag>_<i>.log (stress stdout) and
# out/<tag>.mpstat. Also: out/<tag>_<i>.gc (stop-the-world log), out/<tag>_<i>.t0|.t1 (per-thread CPU at the measured
# window's start and end) and out/<tag>.ss (per-second summed socket queues of the connections to Cassandra).
# Usage: lgstep.sh <tag> <host> <procs> <rate each> <conns> <threads> <K> <dur> <settle> <R|W>
set -u
TAG=$1; HOST=$2; P=$3; RATE=$4; CONNS=$5; THR=$6; K=$7; DUR=$8; SETTLE=$9; MODE=${10}
if [ $MODE = R ]; then RR=1.0; OP=reads; else RR=0; OP=writes; fi
mkdir -p /root/out
# Tags can repeat across runs and phases; a leftover file from a step with more processes would be merged in.
rm -f /root/out/${TAG}_* /root/out/${TAG}.*
S="timeout -k 10 $((DUR + 90)) cassandra-easy-stress run KeyValue --host $HOST --no-schema --prometheusport 0 --no-ramp --threads $THR -p $((K / THR)) --max-connections $CONNS --queue 4000000 --cl ONE"
LC_ALL=C mpstat -P ALL 1 $DUR > /root/out/$TAG.mpstat 2>&1 &
for i in $(seq 1 $P); do
  STRESS_JVM_OPTS="-Xlog:safepoint,gc:file=/root/out/${TAG}_$i.gc:uptime" \
    $S --readrate $RR --rate $RATE -d ${DUR}s --hdr-log /root/out/${TAG}_$i.hlog > /root/out/${TAG}_$i.log 2>&1 &
  echo $! > /root/out/${TAG}_$i.pid
done
# A thread at 100% that migrates between cores shows as a modest busy% on every core: sample threads, not cores.
snap(){ for i in $(seq 1 $P); do
    J=$(pgrep -P $(cat /root/out/${TAG}_$i.pid) java | head -1)
    { echo "# $(date +%s%3N) $J"
      for t in /proc/$J/task/*; do echo "$(basename $t) $(sed 's/^[0-9]* (\(.*\)) /\1\t/' $t/stat 2>/dev/null | awk -F'\t' '{split($2,f," "); gsub(/ /,"_",$1); print $1, f[12], f[13]}')"; done
    } > /root/out/${TAG}_$i.$1
  done; }
( sleep $SETTLE; snap t0; nstat -asz > /root/out/${TAG}.nstat0; sleep $((DUR - SETTLE - 3)); snap t1; nstat -asz > /root/out/${TAG}.nstat1 ) &
# 3 s full-packet capture of two of this host's connections (wire time per request, parsed offline) + one ss -ti dump.
( sleep $((SETTLE + 5))
  L=$(ss -Htn state established '( dport = :9042 )' | awk '{n=0; for (i=1;i<=NF;i++) if ($i ~ /:[0-9]+$/) a[++n]=$i; print a[1]}' | sed 's/\[::ffff://; s/\]//' | head -2)
  F=$(echo "$L" | awk -F: 'NF {printf "%s(port %s)", (n++ ? " or " : ""), $2}')
  IF=$(ip -o route get $HOST | sed -n 's/.* dev \([^ ]*\).*/\1/p')
  [ -n "$F" ] && timeout 3 tcpdump -i $IF -s 0 -U -w /root/out/${TAG}.pcap "tcp and ($F)" 2> /root/out/${TAG}.caplog
  D=$(echo "$L" | awk -F: 'NF {printf "%ssport = :%s", (n++ ? " or " : ""), $2}')
  [ -n "$D" ] && ss -tin state established "( dport = :9042 ) and ( $D )" > /root/out/${TAG}.ssd ) &
# Unread responses wait in this host's Recv-Q; unacked requests in its Send-Q.
( sleep $SETTLE; for s in $(seq 1 $((DUR - SETTLE - 2))); do
    echo "$(date +%s%3N) $(ss -Htn state established '( dport = :9042 )' | awk '{i = ($1 ~ /^[0-9]+$/) ? 1 : 2; n++; r+=$i; s+=$(i+1); if ($i>mr) mr=$i; if ($(i+1)>ms) ms=$(i+1)} END {print n+0, r+0, mr+0, s+0, ms+0}')"
    sleep 1; done ) > /root/out/${TAG}.ss &
wait
for i in $(seq 1 $P); do
  /root/venv/bin/python -I /root/hlog_reduce.py /root/out/${TAG}_$i.hlog $OP $SETTLE $DUR /root/out/${TAG}_$i.json 2>> /root/out/${TAG}_$i.log
done
echo "lgstep $TAG done"
