#!/bin/bash
# Kich ban 1: baseline + cac muc tai. Do do tre tung chang va tai nguyen container.
#   bash experiments/01_load.sh "baseline:15:300 load5:5:180 load30:30:180"
source "$(dirname "$0")/lib.sh"
RUNS=${1:-"baseline:15:300 load5:5:180 load30:30:180"}
for spec in $RUNS; do
  IFS=: read label tps dur <<< "$spec"
  log "== $label: $tps giao dich/giay trong ${dur}s"
  py /opt/pipeline/tools/bench/snapshot.py --label "before_$label" > /dev/null
  sample_stats "$label" & SP=$!
  t0=$(now_iso)
  log "generator: $(gen "$tps" "$dur")"
  t1=$(now_iso)
  sleep 70                                   # cho Spark xu ly het (2 micro-batch)
  touch "$RES/stats_$label.stop"; wait $SP
  echo "$label $t0 $t1 $tps $dur" >> "$RES/windows.txt"
  py /opt/pipeline/tools/bench/latency.py --since "$t0" --until "$t1" --label "$label" --no-gold \
     | grep -E '"(events|p50|p95|p99)"' | tr -d ' \n' ; echo
  py /opt/pipeline/tools/bench/snapshot.py --label "after_$label" > /dev/null
  log "$label xong ($t0 -> $t1)"
done
