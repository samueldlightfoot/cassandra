#!/bin/bash
# Runs ON the orchestrator, unattended: provision -> deploy -> phase 0 -> size fleet -> A -> (gate) -> B -> C ->
# teardown. Every exit path tears the rig down; an independent watchdog does so after WATCHDOG seconds regardless.
# Env: RUN (results dir name), CASS_TYPE, LG_TYPE, LG_START (loadgens for phase 0), PHASES (default "0 A B C"),
#      DRY=1 + DRY_SETS + HEAP for the cheap plumbing rehearsal.
set -u
cd "$(dirname "$0")"; RIG=$PWD; RES=$RIG/../results/${RUN:?}; mkdir -p "$RES"
log(){ echo "$(date -u +%FT%TZ) $*" | tee -a "$RES/master.log"; }
# The watchdog is cancelled on every exit: a stale one would later delete the NEXT run's servers (same names).
# Kill the watchdog's whole process group at once: killing only its sleep lets bash run the teardown next.
unwatch(){ W=$(cat "$RES/watchdog.pid" 2>/dev/null) && kill -9 -- -"$W" 2>/dev/null; true; }
finish(){ log "teardown ($1)"; bash teardown.sh >> "$RES/teardown.log" 2>&1; log "$(tail -1 "$RES/teardown.log")"; unwatch; log "MASTER DONE: $1"; exit 0; }
trap 'finish "killed"' TERM INT
setsid nohup bash -c "echo \$\$ > $RES/watchdog.pid; sleep ${WATCHDOG:-28800}; bash $RIG/teardown.sh > $RES/watchdog.log 2>&1" > /dev/null 2>&1 < /dev/null &
log "watchdog armed: teardown at +${WATCHDOG:-28800}s"
log provision; SSH_KEYS="mac-ed25519 tpc-orch" bash provision.sh ${CASS_TYPE:?} ${LG_TYPE:?} ${LG_START:-2} >> "$RES/provision.log" 2>&1 || { rc=$?; [ $rc = 2 ] && finish "provision refused"; [ $rc = 3 ] && finish "host type not matched"; finish "provision failed"; }
cp hosts.txt "$RES/hosts-p0.txt"
log deploy; bash deploy.sh >> "$RES/deploy.log" 2>&1 || finish "deploy failed"
# SEED=<earlier run>: reuse its Phase 0 results (state + manifest) and start at the next phase (PHASES must start with I).
if [ -n "${SEED:-}" ]; then cp "$RIG/../results/$SEED/state.json" "$RIG/../results/$SEED/manifest.json" "$RES/" || finish "seed $SEED missing"; log "seeded from $SEED"; fi
for ph in ${PHASES:-0 A B C}; do
  if [ "$ph" = A ]; then
    NEED=$(python3 -c "import json;print(json.load(open('$RES/state.json')).get('lg_needed',0))")
    HAVE=$(grep -c '^tpc-lg' hosts.txt)
    if [ "$NEED" -gt "$HAVE" ]; then
      log "fleet: need $NEED loadgens, have $HAVE -> provisioning"
      SSH_KEYS="mac-ed25519 tpc-orch" bash provision.sh $CASS_TYPE $LG_TYPE $NEED >> "$RES/provision.log" 2>&1 || log "fleet: provisioning refused at $(grep -c '^tpc-lg' hosts.txt) loadgens (quota?) — continuing; cells report loadgen-limited where gated"
      bash deploy.sh >> "$RES/deploy.log" 2>&1 || finish "re-deploy failed"
      cp hosts.txt "$RES/hosts-A.txt"
    fi
  fi
  log "phase $ph start"; python3 -u drive.py "$RES" $ph >> "$RES/drive.out" 2>&1; rc=$?; log "phase $ph rc=$rc"
  [ $rc = 0 ] || finish "phase $ph failed"
done
finish "all phases done"
