#!/bin/bash
# Run FROM THE MAC. Interleaved gate A/B: each arm restarts Cassandra (arm.sh) then runs sweep.sh.
# Usage: ab.sh <K> "<rates>" "<cpu groups>" [order] [run tag]   (env RUN tags result dirs; default ab)
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
K=$1; RATES=$2; CPU_GROUPS=$3; ORDER=${4:-"off routed pinned pinned routed off"}
CASS=$(awk '/^tpc-cass/{sub("public=","",$2);print $2}' "$HERE/hosts.txt")
O="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
SEEN=""
for arm in $ORDER; do
  SEEN="$SEEN $arm"; LABEL="${RUN:-ab}-${K}-${arm}-r$(echo $SEEN | tr ' ' '\n' | grep -cx "$arm")"
  OUTA=$(ssh $O root@$CASS "/root/arm.sh $arm '$CPU_GROUPS'" 2>&1)
  echo "$OUTA" | grep -E '^up pid' || { echo "ABORT: $arm did not start"; echo "$OUTA"
    ssh $O root@$CASS "tail -200 /root/cassandra/logs/system.log; tail -50 /root/cass-launch.log" > "$HERE/abort-$LABEL.log" 2>&1
    echo "node logs saved: $HERE/abort-$LABEL.log"; exit 1; }
  bash "$HERE/sweep.sh" "$LABEL" "$K" "$RATES" || exit 1
  { [ "$arm" = pinned ] || [ "$arm" = whole ] || [ "$arm" = wpin ]; } && ssh $O root@$CASS /root/pinned_check.sh > "$HERE/../results/$LABEL/pinned_check.txt"
done
echo "AB DONE $(date -u +%T)"
