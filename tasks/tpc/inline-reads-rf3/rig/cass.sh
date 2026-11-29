#!/bin/bash
# Runs ON the Cassandra node. cass.sh start|stop|status|flags <routing:true|false>
set -u
H=/root/cassandra; export CASSANDRA_CONF=$H/conf; NT=$H/bin/nodetool
pid(){ for p in $(pgrep -x java); do grep -q CassandraDaemon /proc/$p/cmdline 2>/dev/null && echo $p; done; }
case $1 in
  start)
    [ -n "$(pid)" ] && { echo "already running $(pid)"; exit 0; }
    # /root/cpuset (e.g. 6-21) confines the JVM; it sizes pools and shard count from this mask at startup.
    CPUS=$(cat /root/cpuset 2>/dev/null)
    if [ -n "$CPUS" ]; then setsid taskset -c "$CPUS" $H/bin/cassandra -R </dev/null >/root/cass-launch.log 2>&1 &
    else setsid $H/bin/cassandra -R </dev/null >/root/cass-launch.log 2>&1 &
    fi
    for i in $(seq 1 150); do $NT info 2>/dev/null | grep -q 'Native Transport active: true' && break; sleep 2; done
    P=$(pid)
    if [ -z "$P" ] || ! $NT info 2>/dev/null | grep -q 'Native Transport active: true'; then
      echo "START FAILED pid=${P:-none}"; tail -20 /root/cass-launch.log; grep -E 'ERROR|Exception' $H/logs/system.log | tail -20; exit 1
    fi
    echo "up pid=$P cpus=$(taskset -cp $P | awk '{print $NF}')"; tr '\0' '\n' </proc/$P/cmdline | grep -E '^-Xmx|shard_routing|cql_(ingress|read|ingress_read)_routing|cql_inline_reads|shard_cpu_groups' ;;
  stop)
    P=$(pid); [ -z "$P" ] && { echo "not running"; exit 0; }
    kill -9 $P
    # A dying JVM drops out of pgrep before it releases its ports; wait for both or the next start hits BindException.
    for i in $(seq 1 60); do [ -z "$(pid)" ] && ! ss -tln | grep -qE ':(7199|9042) ' && break; sleep 1; done
    echo "stopped" ;;
  status) P=$(pid); echo "pid=${P:-none}"; [ -n "$P" ] && $NT info | grep -E 'Native|Heap' ;;
  flags)  # one switch for all three routing flags, as in the read-sharding A/B
    sed -i -E "s/^(-Dcassandra\.(mutation\.shard_routing|tpc\.cql_ingress_routing|tpc\.cql_read_routing))=.*/\1=$2/" $CASSANDRA_CONF/jvm-server.options
    grep -E '^-Dcassandra\.(mutation|tpc)' $CASSANDRA_CONF/jvm-server.options ;;
esac
