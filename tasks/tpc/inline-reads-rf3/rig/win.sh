#!/bin/bash
# Runs ON a Cassandra node. Sample the Cassandra JVM's CPU ticks (utime+stime) and context switches (all threads)
# with this node's own clock, at $1 s and again $2 s later. Output: two lines "<epoch.ns> <ticks> <ctxsw>".
P=$(for p in $(pgrep -x java); do grep -q CassandraDaemon /proc/$p/cmdline && echo $p; done)
s(){ echo "$(date +%s.%N) $(awk '{print $14+$15}' /proc/$P/stat) $(cat /proc/$P/task/*/status | awk '/ctxt_switches/{s+=$2} END{print s}')"; }
sleep $1; s; sleep $2; s
