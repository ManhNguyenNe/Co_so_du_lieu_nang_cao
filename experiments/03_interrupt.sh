#!/bin/bash
# Kich ban gian doan tac vu: kill cung (docker kill) tung thanh phan giua luc dang co tai, do RTO,
# kiem tra mat / trung du lieu sau khi phuc hoi.
source "$(dirname "$0")/lib.sh"
DOWN=${DOWN:-45}
dup_events() { py -c "
import sys,json; sys.path.insert(0,'/opt/airflow/dags')
from pipeline_lib import store
n=0
for t in ('transactions','ledger_entries','accounts'):
    b=store.read(store.path('bronze',t),columns=['msg_key','source_lsn','op'])
    b=b[b['op']!='r']; n+=int(b.duplicated(['msg_key','source_lsn']).sum())
print(n)"; }

LIST=${1:-"spark debezium kafka"}
for comp in $LIST; do
  label="int_$comp"
  log "== $label: kill $comp sau 60s, dung ${DOWN}s"
  d0=$(dup_events)
  sample_stats "$label" & SP=$!
  t0=$(now_iso)
  ( gen 15 240 > "$RES/gen_$label.txt" ) & GP=$!
  sleep 60
  tk=$(date +%s); docker kill "$comp" > /dev/null; log "da kill $comp"
  sleep "$DOWN"
  ts=$(date +%s); docker start "$comp" > /dev/null; log "da start lai $comp"
  if [ "$comp" = "kafka" ]; then sleep 20; docker exec debezium curl -s http://localhost:8083/connectors/bank-source/status | grep -o '"state":"[A-Z]*"' | tr '\n' ' '; echo; fi
  wait $GP; t1=$(now_iso); log "generator: $(cat "$RES/gen_$label.txt")"
  catch=$(wait_fresh 75); tf=$(date +%s)
  touch "$RES/stats_$label.stop"; wait $SP
  sleep 40
  py /opt/pipeline/tools/bench/snapshot.py --label "after_$label" > /dev/null
  d1=$(dup_events)
  task=$(docker exec debezium curl -s http://localhost:8083/connectors/bank-source/status | grep -o '"state":"[A-Z]*"' | tr '\n' ' ')
  rto=$(( tf - tk ))
  echo "$label kill=$tk start=$ts fresh=$tf down=$DOWN rto_total=$rto catchup_after_start=$((tf-ts)) bronze_dup_events=$((d1-d0)) connector=[$task] window=$t0/$t1" | tee -a "$RES/interrupt.txt"
  py /opt/pipeline/tools/bench/latency.py --since "$t0" --until "$t1" --label "$label" --no-gold \
     | grep -E '"(events|p50|p95|max)"' | tr -d ' \n'; echo
  sleep 30
done
