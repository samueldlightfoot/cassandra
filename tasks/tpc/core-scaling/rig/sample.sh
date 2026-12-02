#!/bin/bash
# Runs ON the Cassandra node, pinned to housekeeping CPUs. Snapshot per-thread CPU and per-CPU time at
# the start and end of a measured window, with mpstat across it. Usage: sample.sh <delay s> <window s> <out dir>
set -u
D=$1; W=$2; OUT=$3; mkdir -p $OUT
HK=$(cat /root/hk); NT="taskset -c $HK /root/cassandra/bin/nodetool"; export CASSANDRA_CONF=/root/cassandra/conf
P=$(/root/rig/cass.sh pid)
snap(){ date +%s%3N > $OUT/$1.ts
  for t in /proc/$P/task/*; do echo "$(basename $t) $(cut -d' ' -f2- $t/stat 2>/dev/null | sed 's/^(\(.*\)) /\1\t/' | awk -F'\t' '{split($2,f," "); gsub(/ /,"_",$1); print $1, f[12], f[13]}')"; done > $OUT/$1.tasks
  # schedstat: on-CPU ns, run-queue wait ns, timeslices -> how long a woken thread waits for a CPU
  for t in /proc/$P/task/*; do echo "$(basename $t) $(sed 's/^[0-9]* (\(.*\)) .*/\1/' $t/stat 2>/dev/null | tr ' ' _) $(cat $t/schedstat 2>/dev/null)"; done > $OUT/$1.sched
  nstat -asz > $OUT/$1.nstat 2>/dev/null
  cp /proc/stat $OUT/$1.procstat; cp /proc/softirqs $OUT/$1.softirqs; }
# No nodetool here: its JMX calls run on Cassandra's CPUs inside the window (the poller already records the pools).
sleep $D; snap start
LC_ALL=C taskset -c $HK mpstat -P ALL 1 $W > $OUT/mpstat.txt 2>&1 &
# Requests the server has not read wait in its Recv-Q; responses not yet acked by the client in its Send-Q.
( for s in $(seq 1 $((W - 1))); do
    echo "$(date +%s%3N) $(ss -Htn state established '( sport = :9042 )' | awk '{i = ($1 ~ /^[0-9]+$/) ? 1 : 2; n++; r+=$i; s+=$(i+1); if ($i>mr) mr=$i; if ($(i+1)>ms) ms=$(i+1)} END {print n+0, r+0, mr+0, s+0, ms+0}')"
    sleep 1; done ) > $OUT/ss.txt &
# 3 s full-packet capture of a few client connections (parsed offline into per-request wire times) + one ss -ti dump.
( sleep 5
  C=$(ss -Htn state established '( sport = :9042 )' | awk '{n=0; for (i=1;i<=NF;i++) if ($i ~ /:[0-9]+$/) a[++n]=$i; print a[2]}' | sed 's/\[::ffff://; s/\]//' | head -6)
  F=$(echo "$C" | awk -F: 'NF {printf "%s(host %s and port %s)", (n++ ? " or " : ""), $1, $2}')
  IF=$(ip -o route get $(echo "$C" | head -1 | cut -d: -f1) | sed -n 's/.* dev \([^ ]*\).*/\1/p')
  echo "$C" > $OUT/cap.conns
  [ -n "$F" ] && taskset -c $HK timeout 3 tcpdump -i $IF -s 0 -U -w $OUT/cap.pcap "tcp and ($F)" 2> $OUT/cap.log
  # TCP detail for the captured connections only: dumping every socket's tcp_info stalled requests (cl3).
  D=$(echo "$C" | awk 'NF {printf "%sdst %s", (n++ ? " or " : ""), $0}')
  [ -n "$D" ] && ss -tin state established "( sport = :9042 ) and ( $D )" > $OUT/ss_detail.txt ) &
sleep $W; snap end; wait
