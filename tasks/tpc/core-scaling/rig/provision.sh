#!/bin/bash
# Create (idempotently) the single-node rig: private net + Cassandra node tpc-cass + loadgens tpc-lg1..N, all hel1.
# Usage: provision.sh <cass type> <loadgen type> <N loadgens>     Writes hosts.txt; exits 2 if a create was refused.
set -uo pipefail
export HCLOUD_TOKEN=$(cat ~/repos/agent-common/.secrets/hcloud.token)
HERE=$(cd "$(dirname "$0")" && pwd)
CT=$1; LT=$2; N=$3; RC=0
hcloud network describe cs-net >/dev/null 2>&1 || {
  hcloud network create --name cs-net --ip-range 10.0.0.0/16 >/dev/null
  hcloud network add-subnet cs-net --network-zone eu-central --type cloud --ip-range 10.0.0.0/24 >/dev/null; }
mk(){ hcloud server describe "$1" >/dev/null 2>&1 && return 0
  hcloud server create --name "$1" --type "$2" --image ubuntu-24.04 --location hel1 --without-ipv6 \
    $(for k in ${SSH_KEYS:-mac-ed25519}; do printf -- '--ssh-key %s ' $k; done) --network cs-net --user-data-from-file "$HERE/$3" >/dev/null 2>"$HERE/create-$1.err" \
    || { echo "CREATE REFUSED $1: $(tail -1 "$HERE/create-$1.err")"; return 2; }; }
mk tpc-cass $CT cloud-init-cass.yaml || RC=2
# HOST_BOGOMIPS=<prefix>: one instance type spans host generations that run Cassandra differently (cl3: +17% CPU per
# read). Re-create the node until its host matches, before any loadgen exists; each rejected node bills one hour.
if [ -n "${HOST_BOGOMIPS:-}" ] && [ $RC = 0 ]; then
  for try in 1 2 3 4; do
    ip=$(hcloud server ip tpc-cass)
    for i in $(seq 1 60); do b=$(ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5 root@$ip "grep -m1 bogomips /proc/cpuinfo | awk '{print \$3}'" 2>/dev/null) && [ -n "$b" ] && break; sleep 5; done
    echo "host check $try: tpc-cass bogomips=$b want=${HOST_BOGOMIPS}*"
    case "$b" in ${HOST_BOGOMIPS}*) break ;; esac
    [ $try = 4 ] && { echo "HOST TYPE NOT MATCHED after 4 nodes"; exit 3; }
    hcloud server delete tpc-cass >/dev/null; mk tpc-cass $CT cloud-init-cass.yaml || exit 2
  done
fi
for i in $(seq 1 $N); do mk tpc-lg$i $LT cloud-init-loadgen.yaml || RC=2; done
SSH=(ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5)
: > "$HERE/hosts.txt"
for n in $(hcloud server list -o noheader -o columns=name | grep -E '^tpc-(cass|lg[0-9]+)$' | sort -V); do
  ip=$(hcloud server ip "$n")
  for i in $(seq 1 120); do "${SSH[@]}" root@"$ip" 'test -f /root/READY' 2>/dev/null && break; sleep 5; done
  echo "$n public=$ip private=$(hcloud server describe "$n" -o json | jq -r '.private_net[0].ip') type=$(hcloud server describe "$n" -o json | jq -r '.server_type.name')" >> "$HERE/hosts.txt"
done
cat "$HERE/hosts.txt"; exit $RC
