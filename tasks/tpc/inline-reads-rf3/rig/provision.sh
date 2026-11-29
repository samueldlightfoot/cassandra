#!/bin/bash
# Create the RF=3 rig: private net + 3 Cassandra nodes + loadgen, all hel1. Idempotent per resource.
# Usage: provision.sh [cass_type=ccx33] [loadgen_type=ccx43]
set -euo pipefail
export HCLOUD_TOKEN=$(cat ~/repos/agent-common/.secrets/hcloud.token)
HERE=$(cd "$(dirname "$0")" && pwd)
CASS_TYPE=${1:-ccx33}; LG_TYPE=${2:-ccx43}
NODES="tpc-c1 tpc-c2 tpc-c3"

hcloud network describe tpc-net >/dev/null 2>&1 || {
  hcloud network create --name tpc-net --ip-range 10.0.0.0/16
  hcloud network add-subnet tpc-net --network-zone eu-central --type cloud --ip-range 10.0.0.0/24
}
mk() {  # name type cloud-init
  hcloud server describe "$1" >/dev/null 2>&1 && { echo "$1 exists"; return; }
  hcloud server create --name "$1" --type "$2" --image ubuntu-24.04 --location hel1 \
    $(for k in ${SSH_KEYS:-mac-ed25519}; do printf -- '--ssh-key %s ' $k; done) --network tpc-net --user-data-from-file "$HERE/$3" | tail -1
}
for n in $NODES; do mk $n "$CASS_TYPE" cloud-init-cass.yaml & done
mk tpc-loadgen "$LG_TYPE" cloud-init-loadgen.yaml &
wait

SSH=(ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5)
for n in $NODES tpc-loadgen; do
  ip=$(hcloud server ip "$n")
  until "${SSH[@]}" root@"$ip" 'test -f /root/READY' 2>/dev/null; do sleep 5; done
  priv=$(hcloud server describe "$n" -o json | jq -r '.private_net[0].ip')
  echo "$n public=$ip private=$priv ready"
done | tee "$HERE/hosts.txt"
