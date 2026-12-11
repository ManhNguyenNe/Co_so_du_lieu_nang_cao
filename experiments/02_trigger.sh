#!/bin/bash
# Kich ban danh doi hieu nang - chi phi: chu ky micro-batch 10s / 30s / 60s, cung tai 15 giao dich/giay.
source "$(dirname "$0")/lib.sh"
cd "$ROOT"
silver_versions() { py -c "
import sys; sys.path.insert(0,'/opt/airflow/dags')
from deltalake import DeltaTable
from pipeline_lib import store
v=[DeltaTable(store.path(*p.split('/'))).version() for p in ('silver/fact_transfer','bronze/transactions')]
n=len(DeltaTable(store.path('silver','fact_transfer')).file_uris())
print(v[0], v[1], n)"; }

LIST=${1:-"10 30 60"}
for T in $LIST; do
  label="trig${T}"
  log "== $label: STREAM_TRIGGER=$T seconds"
  STREAM_TRIGGER="$T seconds" docker compose -f docker-compose.yml -f experiments/compose.trigger.yml up -d --no-deps spark 2>&1 | tail -1
  until docker logs spark 2>&1 | grep -q "Streaming started: trigger=$T seconds"; do sleep 5; done
  sleep 90                                    # bo qua batch dau (bao tri OPTIMIZE/VACUUM sau khoi dong)
  read v0s v0b f0 <<< "$(silver_versions)"
  sample_stats "$label" & SP=$!
  t0=$(now_iso); log "generator: $(gen 15 180)"; t1=$(now_iso)
  sleep $(( T * 2 + 20 ))
  touch "$RES/stats_$label.stop"; wait $SP
  read v1s v1b f1 <<< "$(silver_versions)"
  echo "$label $t0 $t1 15 180 silver_commits=$((v1s-v0s)) bronze_commits=$((v1b-v0b)) silver_files_before=$f0 silver_files_after=$f1" >> "$RES/windows.txt"
  py /opt/pipeline/tools/bench/latency.py --since "$t0" --until "$t1" --label "$label" --no-gold \
     | grep -E '"(events|p50|p95)"' | tr -d ' \n'; echo
  log "$label xong: silver_commits=$((v1s-v0s)) bronze_commits=$((v1b-v0b)) files $f0->$f1"
done
# tra ve cau hinh goc (30 giay, khong override)
docker compose up -d --no-deps spark 2>&1 | tail -1
until docker logs spark 2>&1 | grep -q "Streaming started: trigger=30 seconds"; do sleep 5; done
log "Spark tro ve trigger 30 giay"
