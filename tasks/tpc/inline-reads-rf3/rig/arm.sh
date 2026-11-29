#!/bin/bash
# Runs ON the Cassandra node. Restart Cassandra into one gate arm and prove the config took.
# Usage: arm.sh off | routed | pinned | whole | inline | wroute | wpin "<cpu groups, e.g. 0-3;4-15;16-27;28-31>"
#   routed/pinned = local read handed to the shard thread (two handoffs); whole = the whole read routed to the
#   shard at native ingress (cql_ingress_read_routing), local read inline there. pinned/whole pin shard threads.
#   inline = SEDA with cql_inline_reads only: a routable read runs to completion on its netty event loop.
#   wroute = write shard routing (mutation.shard_routing + cql_ingress_routing; read routing off); wpin = wroute +
#   shard threads pinned per the groups argument (one CPU per group = one shard per core).
#   shards4x / cw6 = off with a config-only contention fix: 24 memtable shards (4x 6 cores) / concurrent_writes 6.
set -eu
O=/root/cassandra/conf/jvm-server.options
# Drain first: flushes every memtable (system tables included) so the restart has no commitlog to replay.
CASSANDRA_CONF=/root/cassandra/conf /root/cassandra/bin/nodetool drain >/dev/null 2>&1 || true
/root/cass.sh stop
sed -i '/^-Dcassandra.tpc.shard_cpu_groups=/d; /^-Dcassandra.memtable.shard.count=/d' $O
sed -i 's/^concurrent_writes: .*/concurrent_writes: 32/' /root/cassandra/conf/cassandra.yaml
sed -i 's/^-Dcassandra.tpc.cql_ingress_read_routing=.*/-Dcassandra.tpc.cql_ingress_read_routing=false/; s/^-Dcassandra.tpc.cql_inline_reads=.*/-Dcassandra.tpc.cql_inline_reads=false/' $O
case $1 in
  off)    /root/cass.sh flags false ;;
  routed) /root/cass.sh flags true ;;
  pinned) /root/cass.sh flags true; echo "-Dcassandra.tpc.shard_cpu_groups=$2" >> $O ;;
  whole)  /root/cass.sh flags true; echo "-Dcassandra.tpc.shard_cpu_groups=$2" >> $O
          sed -i 's/^-Dcassandra.tpc.cql_read_routing=.*/-Dcassandra.tpc.cql_read_routing=false/; s/^-Dcassandra.tpc.cql_ingress_read_routing=.*/-Dcassandra.tpc.cql_ingress_read_routing=true/' $O ;;
  wroute) /root/cass.sh flags true; sed -i 's/^-Dcassandra.tpc.cql_read_routing=.*/-Dcassandra.tpc.cql_read_routing=false/' $O ;;
  wpin)   /root/cass.sh flags true; sed -i 's/^-Dcassandra.tpc.cql_read_routing=.*/-Dcassandra.tpc.cql_read_routing=false/' $O
          echo "-Dcassandra.tpc.shard_cpu_groups=$2" >> $O ;;
  shards4x) /root/cass.sh flags false; echo "-Dcassandra.memtable.shard.count=24" >> $O ;;
  cw6)    /root/cass.sh flags false; sed -i 's/^concurrent_writes: .*/concurrent_writes: 6/' /root/cassandra/conf/cassandra.yaml ;;
  inline) /root/cass.sh flags false; sed -i 's/^-Dcassandra.tpc.cql_inline_reads=.*/-Dcassandra.tpc.cql_inline_reads=true/' $O ;;
  *) echo "unknown arm $1"; exit 1 ;;
esac
# Every sweep refills, so carry no stress data across arms. Only the stress keyspace: the commitlog and system
# tables hold cluster metadata and must survive.
rm -rf /root/cassandra/data/data/cassandra_easy_stress
/root/cass.sh start
