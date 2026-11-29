#!/bin/bash
# Runs ON the Cassandra node, after load. Prints each live Shard-N thread's allowed CPUs.
P=$(for p in $(pgrep -x java); do grep -q CassandraDaemon /proc/$p/cmdline && echo $p; done)
for t in /proc/$P/task/*; do
  n=$(cat $t/comm); case $n in Shard-*) echo "$n $(grep Cpus_allowed_list $t/status | awk '{print $2}')";; esac
done | sort -V | awk '{a[$2]=a[$2]" "$1} END{for(k in a) print k": "a[k]}'
