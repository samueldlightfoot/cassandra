#!/bin/bash
# Runs ON the Cassandra node. Configure one Cassandra tree in place for the single-node RF=1 rig.
# Usage: apply-conf.sh <tree dir> <private ip>
set -euo pipefail
T=$1; PRIV=$2; HEAP=${3:-16G}; C=$T/conf; Y=$C/cassandra.yaml; O=$C/jvm-server.options
mkdir -p $T/logs $T/data
sed -i "s/^listen_address: .*/listen_address: $PRIV/; s/^rpc_address: .*/rpc_address: $PRIV/" $Y
sed -i "s/- seeds: \"127.0.0.1:7000\"/- seeds: \"$PRIV:7000\"/" $Y
sed -i 's/^auto_snapshot: true/auto_snapshot: false/' $Y
sed -i '/^    default:$/{n;s/inherits: skiplist/inherits: trie/}' $Y
# Memtable-resident dataset: no space-triggered flush. Off-heap memtable data keeps overwrite churn off the heap.
sed -i 's/^# memtable_heap_space: .*/memtable_heap_space: 2048MiB/; s/^# commitlog_total_space: .*/commitlog_total_space: 32768MiB/' $Y
sed -i 's/^# memtable_offheap_space: .*/memtable_offheap_space: 4096MiB/; s/^memtable_allocation_type: .*/memtable_allocation_type: offheap_objects/' $Y
# Fixed heap at every core point (G1, JDK 17, as shipped); full GC log kept per arm.
grep -q '^-Xmx' $O || printf '%s\n' -Xms$HEAP -Xmx$HEAP >> $O
grep -q '^-Xlog:gc\*' $O || echo "-Xlog:gc*,safepoint:file=$T/logs/gc.log:time,uptimenanos,tid:filecount=10,filesize=50m" >> $O
for f in cassandra.mutation.shard_routing cassandra.tpc.cql_ingress_routing cassandra.tpc.cql_read_routing cassandra.tpc.cql_ingress_read_routing cassandra.tpc.cql_inline_reads cassandra.tpc.async_coordinator_reads; do
  grep -q "^-D$f=" $O || echo "-D$f=false" >> $O
done
cp $Y $Y.base; cp $O $O.base
echo "configured $T"
