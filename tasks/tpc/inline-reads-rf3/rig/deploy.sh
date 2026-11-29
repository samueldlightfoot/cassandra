#!/bin/bash
# Ship the Mac-built tree + node scripts to every Cassandra node (seed = tpc-c1) and the stress jar to the loadgen.
# rsync retries: the Mac->Hetzner path has corrupted packets mid-transfer (sshd "message authentication code
# incorrect"); rsync resumes.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
# The Cassandra tree is the nearest ancestor holding build.xml; set REPO when the rig lives outside it.
REPO=${REPO:-$HERE}; while [ ! -f "$REPO/build.xml" ] && [ "$REPO" != / ]; do REPO=$(dirname "$REPO"); done
SSHO="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=10 -o ServerAliveInterval=10 -o ServerAliveCountMax=3"
pub(){ awk -v n=$1 '$1==n{sub("public=","",$2);print $2}' "$HERE/hosts.txt"; }
priv(){ awk -v n=$1 '$1==n{sub("private=","",$3);print $3}' "$HERE/hosts.txt"; }
retry(){ for i in 1 2 3 4 5 6; do "$@" && return 0; echo "retry $i: $*" >&2; sleep 5; done; return 1; }
md5(){ if command -v md5sum >/dev/null; then md5sum "$1" | cut -c1-32; else md5 -q "$1"; fi; }
SEED=$(priv tpc-c1); STRESS=$(ls ~/repos/cassandra-easy-stress/build/libs/*-all.jar | tail -1)
for n in tpc-c1 tpc-c2 tpc-c3; do
  H=$(pub $n)
  retry rsync -az --delete --timeout=60 -e "ssh $SSHO" \
    --include='/bin/***' --include='/conf/***' --include='/lib/***' --include='/tools/***' --include='/pylib/***' \
    --include='/build/' --include='/build/apache-cassandra-*.jar' --include='/build/lib/***' \
    --exclude='*' "$REPO/" root@"$H":/root/cassandra/ || exit 1
  retry rsync -a --timeout=60 -e "ssh $SSHO" "$HERE/apply-conf.sh" "$HERE/cass.sh" "$HERE/arm.sh" "$HERE/irq.sh" "$HERE/c2c.c" "$HERE/blocks.py" root@"$H":/root/ || exit 1
  CJ=$(ls "$REPO"/build/apache-cassandra-*-SNAPSHOT.jar)
  [ "$(ssh $SSHO root@"$H" "sync; md5sum /root/cassandra/build/$(basename $CJ) | cut -c1-32")" = "$(md5 "$CJ")" ] || { echo "$n: cassandra jar checksum mismatch"; exit 1; }
  ssh $SSHO root@"$H" "jar tf /root/cassandra/build/apache-cassandra-*-SNAPSHOT.jar | grep -c 'service/reads/ShardReads.class' && bash /root/apply-conf.sh $(priv $n) $SEED >/dev/null && gcc -O2 -pthread -o /root/c2c /root/c2c.c && echo $n configured" || exit 1
done
LG=$(pub tpc-loadgen)
# Verify by checksum and sync: a copy once came back truncated (41 of 117 MB) after a reboot.
SUM=$(md5 "$STRESS")
stress_ok(){ rsync -a --checksum --timeout=60 -e "ssh $SSHO" "$STRESS" root@"$LG":/root/ecs-all.jar \
  && [ "$(ssh $SSHO root@"$LG" 'sync; md5sum /root/ecs-all.jar | cut -c1-32')" = "$SUM" ]; }
retry stress_ok || exit 1
ssh $SSHO root@"$LG" 'printf "#!/bin/sh\nexec java -jar /root/ecs-all.jar \"\$@\"\n" > /usr/local/bin/cassandra-easy-stress && chmod +x /usr/local/bin/cassandra-easy-stress'
echo "deployed: seed=$SEED loadgen=$LG"
