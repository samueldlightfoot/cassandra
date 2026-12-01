#!/bin/bash
# Runs ON a loadgen. One measured step: P stress processes at a fixed offered rate each, for DUR s (the first
# SETTLE s are settle time, not measured). Leaves out/<tag>_<i>.json (histogram + per-second completions, reduced
# from a lossless per-second HdrHistogram interval log), out/<tag>_<i>.hlog, out/<tag>_<i>.log (stress stdout) and
# out/<tag>.mpstat.
# Usage: lgstep.sh <tag> <host> <procs> <rate each> <conns> <threads> <K> <dur> <settle> <R|W>
set -u
TAG=$1; HOST=$2; P=$3; RATE=$4; CONNS=$5; THR=$6; K=$7; DUR=$8; SETTLE=$9; MODE=${10}
if [ $MODE = R ]; then RR=1.0; OP=reads; else RR=0; OP=writes; fi
mkdir -p /root/out
# Tags can repeat across runs and phases; a leftover file from a step with more processes would be merged in.
rm -f /root/out/${TAG}_* /root/out/${TAG}.mpstat
S="timeout -k 10 $((DUR + 90)) cassandra-easy-stress run KeyValue --host $HOST --no-schema --prometheusport 0 --no-ramp --threads $THR -p $((K / THR)) --max-connections $CONNS --queue 4000000 --cl ONE"
LC_ALL=C mpstat -P ALL 1 $DUR > /root/out/$TAG.mpstat 2>&1 &
for i in $(seq 1 $P); do
  $S --readrate $RR --rate $RATE -d ${DUR}s --hdr-log /root/out/${TAG}_$i.hlog > /root/out/${TAG}_$i.log 2>&1 &
done
wait
for i in $(seq 1 $P); do
  /root/venv/bin/python -I /root/hlog_reduce.py /root/out/${TAG}_$i.hlog $OP $SETTLE $DUR /root/out/${TAG}_$i.json 2>> /root/out/${TAG}_$i.log
done
echo "lgstep $TAG done"
