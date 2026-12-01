#!/bin/bash
# Run FROM THE MAC. Create the orchestrator (if absent), ship trees + rig + jars + token, start master.sh detached.
# Usage: launch.sh <run name>   env as master.sh (CASS_TYPE, LG_TYPE, LG_START, PHASES, DRY, DRY_SETS, HEAP, WATCHDOG)
set -euo pipefail
RUN=$1; HERE=$(cd "$(dirname "$0")" && pwd)
export HCLOUD_TOKEN=$(cat ~/repos/agent-common/.secrets/hcloud.token)
O="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=10 -o ServerAliveInterval=10"
tree(){ case $1 in head) echo ~/repos/fork/cassandra-trunk-head ;; base) echo ~/repos/fork/cassandra-trunk-base ;; branch) echo ~/repos/fork/cassandra ;; esac; }
STRESS=~/repos/cassandra-easy-stress/build/libs/cassandra-easy-stress-10-all.jar
md5f(){ md5 -q "$1"; }
# Provenance: every tree must be a clean checkout whose jar was built from its HEAD.
: > /tmp/jars.md5.$$
for t in head base branch; do
  d=$(tree $t); [ -z "$(git -C $d status --porcelain)" ] || { echo "$t tree $d is dirty"; exit 1; }
  J=$(ls $d/build/apache-cassandra-*-SNAPSHOT.jar)
  sha=$(unzip -p $J META-INF/MANIFEST.MF | awk '/Git-SHA/{print $2}' | tr -d '\r')
  [ "$sha" = "$(git -C $d rev-parse HEAD)" ] || { echo "$t jar built from $sha, tree at $(git -C $d rev-parse HEAD)"; exit 1; }
  echo "$t $(md5f $J) $sha" >> /tmp/jars.md5.$$
done
[ -z "$(git -C ~/repos/cassandra-easy-stress status --porcelain)" ] || { echo "stress tree dirty"; exit 1; }
echo "stress $(md5f $STRESS) $(git -C ~/repos/cassandra-easy-stress rev-parse HEAD)" >> /tmp/jars.md5.$$
cat /tmp/jars.md5.$$
if ! hcloud server describe tpc-orch >/dev/null 2>&1; then
  hcloud server create --name tpc-orch --type cpx22 --image ubuntu-24.04 --location hel1 --without-ipv6 --ssh-key mac-ed25519 --user-data-from-file "$HERE/cloud-init-orch.yaml" | tail -1
fi
OR=$(hcloud server ip tpc-orch)
until ssh $O root@$OR 'test -f /root/READY && which hcloud' >/dev/null 2>&1; do sleep 5; done
if ! hcloud ssh-key describe tpc-orch >/dev/null 2>&1; then
  ssh $O root@$OR 'cat /root/.ssh/id_ed25519.pub' > /tmp/orch.pub.$$
  hcloud ssh-key create --name tpc-orch --public-key-from-file /tmp/orch.pub.$$ >/dev/null
fi
W=/root/work
ssh $O root@$OR "mkdir -p $W/trees $W/rig /root/repos/agent-common/.secrets"
retry(){ for i in 1 2 3 4 5 6; do "$@" && return 0; echo "retry $i" >&2; sleep 5; done; return 1; }
for t in head base branch; do
  retry rsync -az --delete --timeout=120 -e "ssh $O" --include='/bin/***' --include='/conf/***' --include='/lib/***' \
    --include='/tools/***' --include='/pylib/***' --include='/build/' --include='/build/apache-cassandra-*.jar' \
    --include='/build/lib/***' --exclude='*' $(tree $t)/ root@$OR:$W/trees/$t/
done
retry rsync -a --timeout=120 -e "ssh $O" --exclude=hosts.txt --exclude='create-*.err' "$HERE/" root@$OR:$W/rig/
retry rsync -a --timeout=300 -e "ssh $O" "$STRESS" root@$OR:$W/ecs-all.jar
rsync -a -e "ssh $O" /tmp/jars.md5.$$ root@$OR:$W/jars.md5
rsync -a -e "ssh $O" ~/repos/agent-common/.secrets/hcloud.token root@$OR:/root/repos/agent-common/.secrets/
ssh $O root@$OR "cd $W && awk '{print \$2\"  trees/\"\$1\"/build/\"}' jars.md5 >/dev/null; for t in head base branch; do echo \$t \$(md5sum trees/\$t/build/apache-cassandra-*-SNAPSHOT.jar | cut -c1-32); done; md5sum ecs-all.jar | cut -c1-32"
# One run at a time: rig names are shared, so a second master or an orphaned watchdog would tear the run down.
if ssh $O root@$OR "pgrep -f '[b]ash master.sh'" >/dev/null; then echo "a master.sh is already running on tpc-orch"; exit 1; fi
ssh $O root@$OR "for p in \$(pgrep -f 'sleep [0-9]+; bash .*teardown.sh'); do kill -9 -- -\$p; done; true"
ENV="RUN=$RUN CASS_TYPE=${CASS_TYPE:?} LG_TYPE=${LG_TYPE:?} LG_START=${LG_START:-2} PHASES='${PHASES:-0 A B C}' DRY=${DRY:-0} DRY_SETS='${DRY_SETS:-}' HEAP=${HEAP:-16G} WATCHDOG=${WATCHDOG:-28800} SEED=${SEED:-}"
ssh -n -f $O root@$OR "cd $W/rig && $ENV setsid nohup bash master.sh > /root/master-$RUN.out 2>&1 < /dev/null &" > /dev/null 2>&1
sleep 5; ssh $O root@$OR "pgrep -f 'bash master.sh' >/dev/null && echo launched || { echo NOT RUNNING; tail -5 /root/master-$RUN.out; }"
echo "orchestrator $OR; results on it at $W/results/$RUN"
