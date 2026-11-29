#!/bin/bash
# Run FROM THE MAC. Interleaved A/B on the 3-node rig: each arm restarts every node (arm3.sh) then runs sweep3.sh.
# Usage: ab3.sh <K> "<rates>" "<arm order>"   env: RUN (result-dir tag), plus sweep3.sh's (CL, FLUSH, PROCS, ...).
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
K=$1; RATES=$2; ORDER=$3; SEEN=""
for arm in $ORDER; do
  SEEN="$SEEN $arm"; LABEL="${RUN:-ab}-${arm}-r$(echo $SEEN | tr ' ' '\n' | grep -cx "$arm")"
  bash "$HERE/arm3.sh" "$arm" || { echo "ABORT: arm $arm"; exit 1; }
  bash "$HERE/sweep3.sh" "$LABEL" "$K" "$RATES" || exit 1
done
echo "AB DONE $(date -u +%T)"
