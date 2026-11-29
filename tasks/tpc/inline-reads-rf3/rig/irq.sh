#!/bin/bash
# Runs ON the Cassandra node. Paper's IRQ config: irqbalance off, NIC (virtio) IRQs pinned to CPUs outside
# Cassandra's set. Usage: irq.sh <irq cpus, e.g. 0-5>     Prints the resulting affinity per virtio IRQ.
set -u
systemctl stop irqbalance 2>/dev/null; systemctl disable irqbalance 2>/dev/null
echo "irqbalance: $(systemctl is-active irqbalance 2>/dev/null)"
for irq in $(grep -E 'virtio' /proc/interrupts | awk -F: '{print $1}' | tr -d ' '); do
  echo "$1" > /proc/irq/$irq/smp_affinity_list 2>/dev/null
  echo "irq $irq $(grep -E "^ *$irq:" /proc/interrupts | awk '{print $NF}') -> $(cat /proc/irq/$irq/smp_affinity_list)"
done
