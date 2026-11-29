#!/bin/bash
# Create the gate rig: private net + Cassandra node + loadgen, all hel1. Idempotent per resource.
# Usage: provision.sh [cass_type=ccx53] [loadgen_type=ccx43]
set -euo pipefail
export HCLOUD_TOKEN=$(cat ~/repos/agent-common/.secrets/hcloud.token)
HERE=$(cd "$(dirname "$0")" && pwd)
CASS_TYPE=${1:-ccx53}; LG_TYPE=${2:-ccx43}

hcloud network describe tpc-net >/dev/null 2>&1 || {
  hcloud network create --name tpc-net --ip-range 10.0.0.0/16
  hcloud network add-subnet tpc-net --network-zone eu-central --type cloud --ip-range 10.0.0.0/24
}
mk() {  # name type cloud-init
  hcloud server describe "$1" >/dev/null 2>&1 && { echo "$1 exists"; return; }
  hcloud server create --name "$1" --type "$2" --image ubuntu-24.04 --location hel1 \
    --ssh-key mac-ed25519 --network tpc-net --user-data-from-file "$HERE/$3" | tail -1
}
mk tpc-cass "$CASS_TYPE" cloud-init-cass.yaml &
mk tpc-loadgen "$LG_TYPE" cloud-init-loadgen.yaml &
wait

SSH=(ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5)
for n in tpc-cass tpc-loadgen; do
  ip=$(hcloud server ip "$n")
  until "${SSH[@]}" root@"$ip" 'test -f /root/READY' 2>/dev/null; do sleep 5; done
  priv=$(hcloud server describe "$n" -o json | jq -r '.private_net[0].ip')
  echo "$n public=$ip private=$priv ready"
done | tee "$HERE/hosts.txt"
