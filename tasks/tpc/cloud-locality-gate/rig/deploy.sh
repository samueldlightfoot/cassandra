#!/bin/bash
# Ship the Mac-built Cassandra tree + stress jar + probe tools to the rig from hosts.txt, apply conf.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
# The Cassandra tree is the nearest ancestor holding build.xml; set REPO when the rig lives outside it.
REPO=${REPO:-$HERE}; while [ ! -f "$REPO/build.xml" ] && [ "$REPO" != / ]; do REPO=$(dirname "$REPO"); done
CASS=$(awk '/^tpc-cass/{sub("public=","",$2);print $2}' "$HERE/hosts.txt")
PRIV=$(awk '/^tpc-cass/{sub("private=","",$3);print $3}' "$HERE/hosts.txt")
LG=$(awk '/^tpc-loadgen/{sub("public=","",$2);print $2}' "$HERE/hosts.txt")
SSHO="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=10 -o ServerAliveInterval=10 -o ServerAliveCountMax=3"
# rsync --timeout, not scp: a stalled scp once hung a deploy for 72 minutes while both servers billed.
CP="rsync -a --partial --timeout=60 -e \"ssh $SSHO\""
STRESS=$(ls ~/repos/cassandra-easy-stress/build/libs/*-all.jar | tail -1)

rsync -az --delete --timeout=60 -e "ssh $SSHO" \
  --include='/bin/***' --include='/conf/***' --include='/lib/***' --include='/tools/***' --include='/pylib/***' \
  --include='/build/' --include='/build/apache-cassandra-*.jar' --include='/build/lib/***' \
  --exclude='*' "$REPO/" root@"$CASS":/root/cassandra/
ssh $SSHO root@"$CASS" "jar tf /root/cassandra/build/apache-cassandra-*-SNAPSHOT.jar | grep -c 'service/reads/ShardReads.class'"
eval $CP "$HERE/apply-conf.sh" "$HERE/cass.sh" "$HERE/arm.sh" "$HERE/pinned_check.sh" "$HERE/irq.sh" "$HERE/../c2c.c" "$HERE/../blocks.py" root@"$CASS":/root/
ssh $SSHO root@"$CASS" "bash /root/apply-conf.sh $PRIV && gcc -O2 -pthread -o /root/c2c /root/c2c.c"

eval $CP "$STRESS" root@"$LG":/root/ecs-all.jar
ssh $SSHO root@"$LG" 'printf "#!/bin/sh\nexec java -jar /root/ecs-all.jar \"\$@\"\n" > /usr/local/bin/cassandra-easy-stress && chmod +x /usr/local/bin/cassandra-easy-stress'
echo "deployed: cass=$CASS ($PRIV) loadgen=$LG"
