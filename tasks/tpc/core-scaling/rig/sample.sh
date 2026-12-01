#!/bin/bash
# Runs ON the Cassandra node, pinned to housekeeping CPUs. Snapshot per-thread CPU and per-CPU time at
# the start and end of a measured window, with mpstat across it. Usage: sample.sh <delay s> <window s> <out dir>
set -u
D=$1; W=$2; OUT=$3; mkdir -p $OUT
HK=$(cat /root/hk); NT="taskset -c $HK /root/cassandra/bin/nodetool"; export CASSANDRA_CONF=/root/cassandra/conf
P=$(/root/rig/cass.sh pid)
snap(){ date +%s%3N > $OUT/$1.ts
  for t in /proc/$P/task/*; do echo "$(basename $t) $(cut -d' ' -f2- $t/stat 2>/dev/null | sed 's/^(\(.*\)) /\1\t/' | awk -F'\t' '{split($2,f," "); gsub(/ /,"_",$1); print $1, f[12], f[13]}')"; done > $OUT/$1.tasks
  cp /proc/stat $OUT/$1.procstat; cp /proc/softirqs $OUT/$1.softirqs; }
# No nodetool here: its JMX calls run on Cassandra's CPUs inside the window (the poller already records the pools).
sleep $D; snap start
LC_ALL=C taskset -c $HK mpstat -P ALL 1 $W > $OUT/mpstat.txt 2>&1 &
sleep $W; snap end; wait
