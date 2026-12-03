#!/bin/bash
# Runs ON the orchestrator. Ship the three Cassandra trees + node scripts to tpc-cass and the stress jar + step
# scripts to every loadgen; verify every jar by md5 against jars.md5 (written on the Mac at build time).
# Layout on the orchestrator: <work>/trees/{head,base,branch}/, <work>/rig/, <work>/ecs-all.jar, <work>/jars.md5
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); W=$(cd "$HERE/.." && pwd)
SSHO="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=10 -o ServerAliveInterval=10"
pub(){ awk -v n=$1 '$1==n{sub("public=","",$2);print $2}' "$HERE/hosts.txt"; }
priv(){ awk -v n=$1 '$1==n{sub("private=","",$3);print $3}' "$HERE/hosts.txt"; }
retry(){ for i in 1 2 3 4 5 6; do "$@" && return 0; echo "retry $i: $*" >&2; sleep 5; done; return 1; }
want(){ awk -v k=$1 '$1==k{print $2}' "$W/jars.md5"; }
N=$(pub tpc-cass); NP=$(priv tpc-cass)
TREES=${TREES:-head base branch}
ssh $SSHO root@$N "mkdir -p /root/rig $(for t in $TREES; do printf ' /root/trees/%s' $t; done)" || exit 1
for t in $TREES; do
  retry rsync -az --delete --timeout=120 -e "ssh $SSHO" --exclude='data/' --exclude='logs/' "$W/trees/$t/" root@$N:/root/trees/$t/ || exit 1
  got=$(ssh $SSHO root@$N "sync; md5sum /root/trees/$t/build/apache-cassandra-*-SNAPSHOT.jar | cut -c1-32")
  [ "$got" = "$(want $t)" ] || { echo "$t jar md5 $got != $(want $t)"; exit 1; }
  ssh $SSHO root@$N "bash -s" < "$HERE/apply-conf.sh" /root/trees/$t $NP ${HEAP:-16G} || exit 1
done
retry rsync -a --timeout=60 -e "ssh $SSHO" "$HERE/" root@$N:/root/rig/ --exclude=hosts.txt || exit 1
ssh $SSHO root@$N "cd /root/rig && gcc -O2 -pthread -o c2c c2c.c && gcc -O2 -pthread -o calib calib.c && chmod +x *.sh && echo node ready" || exit 1
for lg in $(awk '/^tpc-lg/{print $1}' "$HERE/hosts.txt"); do
  H=$(pub $lg)
  retry rsync -a --checksum --timeout=120 -e "ssh $SSHO" "$W/ecs-all.jar" "$HERE/lgstep.sh" "$HERE/hlog_reduce.py" "$HERE/netecho" root@$H:/root/ || exit 1
  [ "$(ssh $SSHO root@$H 'sync; md5sum /root/ecs-all.jar | cut -c1-32')" = "$(want stress)" ] || { echo "$lg stress jar md5 mismatch"; exit 1; }
  ssh $SSHO root@$H 'printf "#!/bin/sh\nexec java \$STRESS_JVM_OPTS -jar /root/ecs-all.jar \"\$@\"\n" > /usr/local/bin/cassandra-easy-stress && chmod +x /usr/local/bin/cassandra-easy-stress /root/lgstep.sh; echo '$lg' ready' || exit 1
done
echo "deployed node=$N"
