#!/bin/bash
# Runs ON the orchestrator (tpc-orch), unattended: provision → deploy → topology → smoke → C1 ×2 → C2 ×2 → C3 → teardown.
# Every exit path tears the rig down; an independent watchdog tears it down after WATCHDOG seconds regardless.
set -u
cd "$(dirname "$0")"; RIG=$PWD; RES=$RIG/../results; mkdir -p "$RES"
log(){ echo "$(date -u +%FT%TZ) $*" | tee -a /root/master.log; }
finish(){ log "teardown ($1)"; bash teardown.sh >> /root/teardown.log 2>&1; log "$(tail -1 /root/teardown.log)"; log "MASTER DONE: $1"; exit 0; }
O="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=10"
pub(){ awk -v n=$1 '$1==n{sub("public=","",$2);print $2}' hosts.txt; }
NODES="tpc-c1 tpc-c2 tpc-c3"

setsid nohup bash -c "sleep ${WATCHDOG:-14400}; bash $RIG/teardown.sh > /root/watchdog.log 2>&1" > /dev/null 2>&1 < /dev/null &
log "watchdog armed: teardown at +${WATCHDOG:-14400}s"

log provision; SSH_KEYS="mac-ed25519 tpc-orch" bash provision.sh ccx23 ccx53 >> /root/provision.log 2>&1 || finish "provision failed"
cat hosts.txt >> /root/master.log
# A node once rebooted minutes after READY and truncated a freshly copied file: wait until every boot id holds 3 min.
for i in $(seq 1 10); do
  B0=$(for n in $NODES tpc-loadgen; do ssh $O root@$(pub $n) 'cat /proc/sys/kernel/random/boot_id' 2>/dev/null || echo down; done)
  sleep 180
  B1=$(for n in $NODES tpc-loadgen; do ssh $O root@$(pub $n) 'cat /proc/sys/kernel/random/boot_id' 2>/dev/null || echo down; done)
  [ "$B0" = "$B1" ] && ! echo "$B1" | grep -q down && break
  log "boot ids changed or a node is down; waiting again"
done
log deploy; bash deploy.sh >> /root/deploy.log 2>&1 || finish "deploy failed"

for n in $NODES; do echo "$n $(ssh $O root@$(pub $n) 'cd /root; for i in 1 2; do ./c2c > c$i.txt && python3 -I blocks.py c$i.txt | tail -1; done' | paste -sd' ' -)"; done | tee "$RES/topology.txt" >> /root/master.log
bash nodes-setup.sh "1-3 0" "1-3 0" "1-3 0" >> /root/master.log 2>&1
bash arm3.sh off >> /root/master.log 2>&1 || finish "cluster did not start"
UN=$(ssh $O root@$(pub tpc-c1) 'CASSANDRA_CONF=/root/cassandra/conf /root/cassandra/bin/nodetool status' | grep -c '^UN')
log "ring: $UN UN"; [ "$UN" = 3 ] || finish "ring has $UN UN nodes"

# Smoke: every node must inline reads and never contact another replica from an inline read.
bash arm3.sh inline >> /root/master.log 2>&1 || finish "inline arm did not start"
WARM=5 MEAS=35 bash sweep3.sh smoke-inline 100000 "50000" >> /root/master.log 2>&1 || finish "smoke sweep failed"
CA=$(grep counters_after "$RES/smoke-inline/summary.txt")
log "smoke: $CA"
echo "$CA" | grep -qE 'CqlInlineReadNotLocal=[1-9]' && finish "smoke: inline read contacted a remote replica"
[ "$(echo "$CA" | grep -oE 'CqlInlineReads=[1-9][0-9]*' | wc -l)" = 3 ] || finish "smoke: inline did not fire on every node"

log "C1 start"; RUN=c1 PROCS=3 bash ab3.sh 500000 '125000 200000 240000 300000' 'off inline inline off' >> /root/c1.log 2>&1; log "C1 rc=$?"
log "C2 start"; RUN=c2 FLUSH=true PROCS=3 bash ab3.sh 500000 '125000 175000 225000 300000' 'off inline inline off' >> /root/c2.log 2>&1; log "C2 rc=$?"
log "C3 start"; RUN=c3 CL=QUORUM PROCS=3 bash ab3.sh 500000 '60000 100000 130000' 'off off' >> /root/c3.log 2>&1; log "C3 rc=$?"
finish "all cells attempted"
