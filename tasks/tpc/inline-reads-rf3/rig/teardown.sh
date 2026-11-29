#!/bin/bash
# Delete the RF=3 rig and PROVE it is gone: a failing hcloud call prints nothing, so require the list calls to
# exit 0 with no rows, retrying until they do.
export HCLOUD_TOKEN=$(cat ~/repos/agent-common/.secrets/hcloud.token)
for i in $(seq 1 120); do
  for s in tpc-c1 tpc-c2 tpc-c3 tpc-loadgen; do hcloud server describe $s >/dev/null 2>&1 && hcloud server delete $s >/dev/null 2>&1; done
  hcloud network describe tpc-net >/dev/null 2>&1 && hcloud network delete tpc-net >/dev/null 2>&1
  # Match rig names only: an orchestrator server may legitimately outlive the rig.
  if out=$(hcloud server list -o noheader -o columns=name 2>&1) && ! echo "$out" | grep -qE '^tpc-(c[123]|loadgen)$' \
     && nets=$(hcloud network list -o noheader -o columns=name 2>&1) && ! echo "$nets" | grep -qx tpc-net; then
    echo "TEARDOWN VERIFIED $(date -u +%T): no rig servers, no rig network"; exit 0
  fi
  sleep 30
done
echo "TEARDOWN NOT VERIFIED after 60 min — servers may still be billing"; exit 1
