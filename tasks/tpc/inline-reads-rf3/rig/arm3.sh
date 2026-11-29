#!/bin/bash
# Run FROM THE MAC. Restart every node into one arm, one at a time (c1 first: it is the seed).
# Usage: arm3.sh off|inline     Exit 1 if any node fails to come up.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
O="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
for n in tpc-c1 tpc-c2 tpc-c3; do
  H=$(awk -v n=$n '$1==n{sub("public=","",$2);print $2}' "$HERE/hosts.txt")
  OUT=$(ssh $O root@$H "/root/arm.sh $1 x" 2>&1)
  echo "$OUT" | grep -E '^up pid' | sed "s/^/$n /" || { echo "ABORT: $n did not start in arm $1"; echo "$OUT" | tail -20; exit 1; }
done
