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
# Qualify the node before any loadgen exists; a rejected node is deleted and re-created (each bills one hour).
# HOST_BOGOMIPS=<prefix>: one instance type spans host generations that run Cassandra differently (cl3: +17% CPU per
# read).
# CPU_EVEN=<fraction>: every CPU must reach that fraction of the median in a 20 s all-CPU run of calib (q1: one
# 8-CPU group ran it at a third of the others, which makes H(N) and so the scaling ratio meaningless on that node).
NSSH=(ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5)
qualify(){   # -> 0 ok, 1 reject (re-create), 2 unreachable (stop)
  local ip=$1 b=""
  for i in $(seq 1 60); do b=$("${NSSH[@]}" root@$ip "grep -m1 bogomips /proc/cpuinfo | awk '{print \$3}'" 2>/dev/null) && [ -n "$b" ] && break; sleep 5; done
  echo "host check: tpc-cass bogomips=$b want=${HOST_BOGOMIPS:-any}*"
  [ -n "$b" ] || { echo "HOST CHECK: tpc-cass unreachable over ssh (orchestrator key?)"; return 2; }
  case "$b" in ${HOST_BOGOMIPS:-}*) ;; *) return 1 ;; esac
  [ -n "${CPU_EVEN:-}" ] || return 0
  for i in $(seq 1 120); do "${NSSH[@]}" root@$ip 'test -f /root/READY && which gcc' >/dev/null 2>&1 && break; sleep 5; done
  scp -q -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "$HERE/calib.c" root@$ip:/root/calib.c || return 2
  local out; out=$("${NSSH[@]}" root@$ip 'gcc -O2 -pthread -o /root/calib-q /root/calib.c && /root/calib-q l2 20 $(seq 0 $(($(nproc) - 1)))') || return 2
  echo "cpu check: $out"
  python3 -c "
import sys
d = {int(c): float(v) for c, v in (x.split(':') for x in sys.argv[1].split('cpus=')[1].split(','))}
med = sorted(d.values())[len(d) // 2]
slow = {c: round(v / med, 2) for c, v in d.items() if v < $CPU_EVEN * med}
print('cpu check: median', round(med), 'slow (fraction of median):', slow or 'none')
sys.exit(1 if slow else 0)" "$out"
}
if [ -n "${HOST_BOGOMIPS:-}${CPU_EVEN:-}" ] && [ $RC = 0 ]; then
  for try in 1 2 3 4; do
    qualify "$(hcloud server ip tpc-cass)"; q=$?
    [ $q = 0 ] && { echo "node qualified on try $try"; break; }
    [ $q = 2 ] && exit 2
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
