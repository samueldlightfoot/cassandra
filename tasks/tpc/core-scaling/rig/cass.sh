#!/bin/bash
# Runs ON the Cassandra node. cass.sh start|stop|pid
#   /root/cassandra -> the active tree; /root/cpuset = Cassandra's CPUs; /root/hk = housekeeping CPUs (probes, poller,
#   nodetool), which are also the NIC IRQ/RPS CPUs and never in /root/cpuset.
set -u
H=/root/cassandra; export CASSANDRA_CONF=$H/conf
HK=$(cat /root/hk); NT="taskset -c $HK $H/bin/nodetool"
# The poller is also a java process: always succeed, print only the CassandraDaemon pid.
pid(){ for p in $(pgrep -x java); do grep -q CassandraDaemon /proc/$p/cmdline 2>/dev/null && echo $p; done; true; }
case $1 in
  pid) pid ;;
  start)
    [ -n "$(pid)" ] && { echo "already running $(pid)"; exit 1; }
    CPUS=$(cat /root/cpuset)
    setsid taskset -c "$CPUS" $H/bin/cassandra -R </dev/null >/root/cass-launch.log 2>&1 &
    # Fail fast if the JVM dies during start-up instead of waiting out the whole timeout.
    for i in $(seq 1 150); do sleep 2; [ $i -gt 5 ] && [ -z "$(pid)" ] && break; $NT info 2>/dev/null | grep -q 'Native Transport active: true' && break; done
    P=$(pid)
    if [ -z "$P" ] || ! $NT info 2>/dev/null | grep -q 'Native Transport active: true'; then
      echo "START FAILED pid=${P:-none}"; tail -20 /root/cass-launch.log; grep -E 'ERROR|Exception' $H/logs/system.log | tail -20; exit 1
    fi
    # Poller: one JVM for the arm's lifetime; exits when Cassandra does.
    rm -f /root/poll.tsv
    setsid taskset -c $HK java -Xmx256m /root/rig/Poll.java $P /root/rig/poll.spec /root/poll.tsv </dev/null >/root/poll.log 2>&1 &
    for i in $(seq 1 30); do [ -s /root/poll.tsv ] && [ $(wc -l < /root/poll.tsv) -ge 2 ] && break; sleep 1; done
    [ $(wc -l < /root/poll.tsv 2>/dev/null || echo 0) -ge 2 ] || { echo "POLLER FAILED"; cat /root/poll.log; exit 1; }
    echo "up pid=$P cpus=$(taskset -cp $P | awk '{print $NF}') tree=$(readlink -f $H)" ;;
  stop)
    P=$(pid); [ -z "$P" ] && { echo "not running"; exit 0; }
    $NT drain >/dev/null 2>&1 || true
    kill -9 $P
    for i in $(seq 1 60); do [ -z "$(pid)" ] && ! ss -tln | grep -qE ':(7199|9042) ' && break; sleep 1; done
    echo "stopped" ;;
esac
