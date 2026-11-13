#!/bin/bash
# Delete the gate rig and PROVE it is gone. An hcloud call that fails (e.g. local DNS outage) prints nothing,
# so "no rows" alone is not evidence: require the list call to exit 0 with no rows, retrying until it does.
export HCLOUD_TOKEN=$(cat ~/repos/agent-common/.secrets/hcloud.token)
for i in $(seq 1 120); do
  for s in tpc-cass tpc-loadgen; do hcloud server describe $s >/dev/null 2>&1 && hcloud server delete $s >/dev/null 2>&1; done
  hcloud network describe tpc-net >/dev/null 2>&1 && hcloud network delete tpc-net >/dev/null 2>&1
  if out=$(hcloud server list -o noheader 2>&1) && [ -z "$out" ] && nets=$(hcloud network list -o noheader 2>&1) && [ -z "$nets" ]; then
    echo "TEARDOWN VERIFIED $(date -u +%T): no servers, no networks"; exit 0
  fi
  sleep 30
done
echo "TEARDOWN NOT VERIFIED after 60 min — servers may still be billing"; exit 1
