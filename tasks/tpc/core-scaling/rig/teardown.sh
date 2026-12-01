#!/bin/bash
# Delete the rig and PROVE it is gone (a failing hcloud call prints nothing). Leaves the orchestrator alone.
export HCLOUD_TOKEN=$(cat ~/repos/agent-common/.secrets/hcloud.token)
for i in $(seq 1 120); do
  for s in $(hcloud server list -o noheader -o columns=name 2>/dev/null | grep -E '^tpc-(cass|lg[0-9]+)$'); do hcloud server delete $s >/dev/null 2>&1; done
  hcloud network describe cs-net >/dev/null 2>&1 && hcloud network delete cs-net >/dev/null 2>&1
  if out=$(hcloud server list -o noheader -o columns=name 2>&1) && ! echo "$out" | grep -qE '^tpc-(cass|lg[0-9]+)$' \
     && nets=$(hcloud network list -o noheader -o columns=name 2>&1) && ! echo "$nets" | grep -qx cs-net; then
    echo "TEARDOWN VERIFIED $(date -u +%T): no rig servers, no rig network"; exit 0
  fi
  sleep 30
done
echo "TEARDOWN NOT VERIFIED after 60 min — servers may still be billing"; exit 1
