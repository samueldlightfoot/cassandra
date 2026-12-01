#!/bin/bash
# Runs ON the Cassandra node. Change one SEDA knob on the running node and read it back.
# Usage: knob.sh ntr|cr|cw|shards <value>  |  knob.sh show
set -eu
HK=$(cat /root/hk); NT="taskset -c $HK /root/cassandra/bin/nodetool"; export CASSANDRA_CONF=/root/cassandra/conf
J="taskset -c $HK java -Xmx128m /root/rig/Jmx.java"
NTR=org.apache.cassandra.transport:type=Native-Transport-Requests
RS=org.apache.cassandra.request:type=ReadStage; MS=org.apache.cassandra.request:type=MutationStage
SH=org.apache.cassandra.db:type=ShardedMemtableConfig
show(){ echo "knobs ntr=$($J get $NTR MaximumPoolSize) cr=$($J get $RS MaximumPoolSize) cw=$($J get $MS MaximumPoolSize) shards=$($J get $SH DefaultShardCount) cpus=$($J get java.lang:type=OperatingSystem AvailableProcessors)"; }
case $1 in
  show) show ;;
  ntr) $J set $NTR MaximumPoolSize $2 >/dev/null; show ;;
  cr) $NT setconcurrency ReadStage $2; show ;;
  cw) $NT setconcurrency MutationStage $2; show ;;
  # A new shard count applies to the next memtable, so switch to one now.
  shards) $J set $SH DefaultShardCount $2 >/dev/null; $NT flush cassandra_easy_stress 2>/dev/null || true; show ;;
  *) echo "unknown knob $1"; exit 1 ;;
esac
