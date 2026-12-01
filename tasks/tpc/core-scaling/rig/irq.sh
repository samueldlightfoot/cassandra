#!/bin/bash
# Runs ON the Cassandra node. NIC (virtio) IRQs and receive packet steering onto the housekeeping CPUs, which
# Cassandra never uses. Usage: irq.sh <cpu list, e.g. 0-7>
set -u
systemctl stop irqbalance 2>/dev/null; systemctl disable irqbalance 2>/dev/null
echo "irqbalance: $(systemctl is-active irqbalance 2>/dev/null)"
for irq in $(grep -E 'virtio' /proc/interrupts | awk -F: '{print $1}' | tr -d ' '); do
  echo "$1" > /proc/irq/$irq/smp_affinity_list 2>/dev/null
  echo "irq $irq $(grep -E "^ *$irq:" /proc/interrupts | awk '{print $NF}') -> $(cat /proc/irq/$irq/smp_affinity_list)"
done
MASK=$(python3 -c 'import sys
m=0
for p in sys.argv[1].split(","):
    a,_,b=p.partition("-")
    for c in range(int(a),int(b or a)+1): m|=1<<c
h=format(m,"x"); h=h.zfill((len(h)+7)//8*8)
print(",".join(h[i:i+8] for i in range(0,len(h),8)))' "$1")
for q in /sys/class/net/*/queues/rx-*; do
  case $q in */lo/*) continue ;; esac
  echo $MASK > $q/rps_cpus; echo 32768 > $q/rps_flow_cnt
  echo "rps $q=$(cat $q/rps_cpus)"
done
