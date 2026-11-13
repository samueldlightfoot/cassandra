#!/bin/bash
# Per-node CPU confinement + NIC IRQ placement. Usage: nodes-setup.sh "<c1 cpuset> <c1 irq>" "<c2 ...>" "<c3 ...>"
# Pick them from each node's measured L3 groups (c2c twice) — the layout differs per instance.
HERE=$(cd "$(dirname "$0")" && pwd)
O="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
pub(){ awk -v n=$1 '$1==n{sub("public=","",$2);print $2}' "$HERE/hosts.txt"; }
SPECS=("$@"); NODES=(tpc-c1 tpc-c2 tpc-c3)
for i in 0 1 2; do
  n=${NODES[$i]}; CPUS=${SPECS[$i]% *}; IRQ=${SPECS[$i]#* }
  echo "$n cpuset=$CPUS irq=$IRQ virtio_irqs=$(ssh $O root@$(pub $n) "echo $CPUS > /root/cpuset; /root/irq.sh $IRQ | grep -cE 'input|output'")"
done
