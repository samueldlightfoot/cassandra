#!/bin/bash
# Runs ON the Cassandra node. Restart Cassandra as one arm and print proof that the config took.
# Usage: arm.sh <tree: head|base|branch> <flags: seda|inline|wpin> [ntr=N] [cr=N] [cw=N] [shards=N]
#   seda   = every TPC flag off (trunk trees ignore them)
#   inline = cql_inline_reads (a routable read runs to completion on its netty event loop)
#   wpin   = write shard routing + ingress routing, one shard thread pinned per cpuset CPU
#   ntr/cr/cw/shards = startup values of native_transport_max_threads / concurrent_reads / concurrent_writes /
#   memtable shard count (absent = shipped default)
set -eu
TREE=$1; FLAGS=$2; shift 2
T=/root/trees/$TREE; [ -d $T ] || { echo "no tree $T"; exit 1; }
/root/rig/cass.sh stop
ln -sfn $T /root/cassandra
C=$T/conf; Y=$C/cassandra.yaml; O=$C/jvm-server.options
cp $Y.base $Y; cp $O.base $O
case $FLAGS in
  seda) ;;
  inline) sed -i 's/^-Dcassandra.tpc.cql_inline_reads=.*/-Dcassandra.tpc.cql_inline_reads=true/' $O ;;
  wpin) sed -i -E 's/^-Dcassandra\.(mutation\.shard_routing|tpc\.cql_ingress_routing)=.*/-Dcassandra.\1=true/' $O
        echo "-Dcassandra.tpc.shard_cpu_groups=$(python3 -c 'import sys
s=[]
for p in open("/root/cpuset").read().strip().split(","):
    a,_,b=p.partition("-"); s+=range(int(a),int(b or a)+1)
print(";".join(map(str,s)))')" >> $O ;;
  *) echo "unknown flags $FLAGS"; exit 1 ;;
esac
for kv in "$@"; do
  k=${kv%%=*}; v=${kv#*=}
  case $k in
    ntr) echo "native_transport_max_threads: $v" >> $Y ;;
    cr) sed -i "s/^concurrent_reads: .*/concurrent_reads: $v/" $Y ;;
    cw) sed -i "s/^concurrent_writes: .*/concurrent_writes: $v/" $Y ;;
    shards) echo "-Dcassandra.memtable.shard.count=$v" >> $O ;;
    *) echo "unknown override $kv"; exit 1 ;;
  esac
done
# Every arm refills: carry no stress data across arms (system tables stay).
rm -rf $T/data/data/cassandra_easy_stress
mkdir -p /root/arm-logs $T/logs; mv $T/logs/gc.log* /root/arm-logs/ 2>/dev/null || true
/root/rig/cass.sh start
P=$(/root/rig/cass.sh pid)
echo "proof jar_md5=$(md5sum $T/build/apache-cassandra-*-SNAPSHOT.jar | cut -c1-32) tree=$TREE flags=$FLAGS overrides=$* cmdline_flags=$(tr '\0' '\n' </proc/$P/cmdline | grep -E 'shard_routing|cql_ingress_routing|cql_inline_reads|shard_cpu_groups|memtable.shard.count' | paste -sd, -)"
/root/rig/knob.sh show
