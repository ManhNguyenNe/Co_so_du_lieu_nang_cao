#!/bin/bash
# Gian doan tang dieu phoi: kill container airflow ngay giua mot lan doi soat dang chay.
# Do: thoi gian container healthy tro lai, thoi gian toi lan doi soat thanh cong ke tiep,
# va chung minh luong du lieu (Spark) van chay trong luc Airflow chet.
source "$(dirname "$0")/lib.sh"
log "== int_airflow"
g0=$(py /opt/pipeline/tools/bench/snapshot.py --label before_int_airflow | grep -o '"gold_version": [0-9]*' | grep -o '[0-9]*$')
docker exec airflow airflow dags trigger bank_reconcile_publish > /dev/null 2>&1
sleep 8
tk=$(date +%s); tk_iso=$(now_iso); docker kill airflow > /dev/null; log "da kill airflow (dang chay doi soat)"
sleep 45
ts=$(date +%s); docker start airflow > /dev/null; log "da start lai airflow"
until [ "$(docker inspect -f '{{.State.Health.Status}}' airflow)" = "healthy" ]; do sleep 3; done
th=$(date +%s); log "airflow healthy sau $((th-ts))s"
wm_written=$(docker logs --since "$tk_iso" spark 2>&1 | grep -c watermark_written)
# doi lan chay bank_reconcile_publish thanh cong dau tien bat dau sau thoi diem kill
while true; do
  ok=$(py -c "
import sys; sys.path.insert(0,'/opt/airflow/dags')
import pandas as pd
from pipeline_lib import store, recon
r=store.read(recon.C_PUBLISH); r=r[r['published_at'].map(store.to_utc) > pd.Timestamp('$tk_iso',tz='UTC')]
print(len(r))")
  [ "$ok" -gt 0 ] && break; sleep 10
done
tp=$(date +%s)
runs=$(docker exec airflow airflow dags list-runs bank_reconcile_publish 2>/dev/null | head -8 | awk -F'|' 'NR>2{print $2,$3}' | tr -s ' ' | tr '\n' ';')
g1=$(py /opt/pipeline/tools/bench/snapshot.py --label after_int_airflow | grep -o '"gold_version": [0-9]*' | grep -o '[0-9]*$')
echo "int_airflow kill=$tk start=$ts healthy=$th publish=$tp down=45 healthy_after_start=$((th-ts)) rto_total=$((tp-tk)) spark_wm_writes_during=$wm_written gold=$g0->$g1 runs=[$runs]" | tee -a "$RES/interrupt.txt"
