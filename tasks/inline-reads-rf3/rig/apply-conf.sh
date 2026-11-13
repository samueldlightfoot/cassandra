#!/bin/bash
# Runs ON the Cassandra node. Edits /root/cassandra/conf in place for the single-node gate rig.
# Usage: apply-conf.sh <private-ip> [seed-ip, default private-ip]
set -euo pipefail
PRIV=$1; SEED=${2:-$1}; C=/root/cassandra/conf; Y=$C/cassandra.yaml
sed -i "s/^listen_address: .*/listen_address: $PRIV/; s/^rpc_address: .*/rpc_address: $PRIV/" $Y
sed -i "s/- seeds: \"127.0.0.1:7000\"/- seeds: \"$SEED:7000\"/" $Y
sed -i 's/^auto_snapshot: true/auto_snapshot: false/' $Y
# TrieMemtable, as on the old rig (the repo default is skiplist).
sed -i '/^    default:$/{n;s/inherits: skiplist/inherits: trie/}' $Y
# Room for a memtable-resident dataset: no space-triggered flush below several GB.
sed -i 's/^# memtable_heap_space: .*/memtable_heap_space: 2048MiB/; s/^# commitlog_total_space: .*/commitlog_total_space: 32768MiB/' $Y
# Off-heap memtable data: with heap_buffers, overwrite-heavy writes keep superseded data live on-heap until flush
# (Old Gen +5 GB/min, ~1 s young pauses every ~11 s), so a write A/B measured GC, not the write path.
sed -i 's/^# memtable_offheap_space: .*/memtable_offheap_space: 2048MiB/; s/^memtable_allocation_type: .*/memtable_allocation_type: offheap_objects/' $Y
O=$C/jvm-server.options
grep -q '^-Xmx' $O || printf '%s\n' -Xms8G -Xmx8G >> $O
for f in cassandra.mutation.shard_routing cassandra.tpc.cql_ingress_routing cassandra.tpc.cql_read_routing cassandra.tpc.cql_ingress_read_routing cassandra.tpc.cql_inline_reads; do
  grep -q "^-D$f=" $O || echo "-D$f=false" >> $O
done
grep -nE "^(listen_address|rpc_address|auto_snapshot|memtable_heap_space|commitlog_total_space|commitlog_sync):|seeds:|inherits: trie" $Y
grep -nE '^-Xm|^-Dcassandra\.(mutation|tpc)' $O
