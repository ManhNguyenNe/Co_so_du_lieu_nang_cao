#!/bin/bash
# Ham dung chung cho cac kich ban thuc nghiem (chay tren may host bang Git Bash).
export MSYS_NO_PATHCONV=1
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RES="$ROOT/experiments/results"
mkdir -p "$RES"
OUTC=/opt/pipeline/tools/bench/out      # thu muc ket qua ben trong container airflow (= tools/bench/out)

now_iso() { date -u +%Y-%m-%dT%H:%M:%S; }
log() { echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$RES/experiment.log"; }
py() { docker exec airflow python -W ignore "$@"; }
pyroot() { docker exec -u root airflow /home/airflow/.local/bin/python -W ignore "$@"; }

# Sinh tai: gen <tps> <giay>
gen() { docker exec airflow python /opt/pipeline/tools/generator.py --accounts 200 --tps "$1" --duration "$2" | tail -1; }

# Lay mau tai nguyen container moi 5 giay vao file CSV cho toi khi file co ten $2.stop xuat hien
sample_stats() {
  local f="$RES/stats_$1.csv"; echo "ts,name,cpu,mem" > "$f"
  while [ ! -e "$RES/stats_$1.stop" ]; do
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' | \
      sed "s/^/$(date -u +%s),/" >> "$f"
    sleep 3
  done
  rm -f "$RES/stats_$1.stop"
}

# Day file key<TAB>value vao topic Kafka: replay_kafka <file trong tools/bench/out> <topic>
replay_kafka() {
  docker cp "$(cygpath -w "$ROOT/tools/bench/out/$1")" kafka:/tmp/$1 >/dev/null
  docker exec kafka bash -c "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
      --topic $2 --property parse.key=true --property key.separator=\$'\t' < /tmp/$1"
}

# Kich hoat DAG va doi xong, in trang thai: trigger_wait <dag> [file conf trong tools]
trigger_wait() {
  local dag=$1 conf=$2 rid st
  if [ -n "$conf" ]; then
    rid=$(docker exec airflow bash -c "IFS=; airflow dags trigger $dag --conf \$(cat /opt/pipeline/tools/$conf)" 2>/dev/null | grep -o 'manual__[^ |]*' | head -1)
  else
    rid=$(docker exec airflow airflow dags trigger $dag 2>/dev/null | grep -o 'manual__[^ |]*' | head -1)
  fi
  for i in $(seq 1 60); do
    sleep 5
    st=$(docker exec airflow airflow dags list-runs $dag 2>/dev/null | grep "${rid:0:30}" | grep -o -E 'success|failed' | head -1)
    [ -n "$st" ] && break
  done
  echo "$rid $st"
}

# Do tuoi watermark (giay) = now - max_commit_ts
wm_age() { py /opt/pipeline/tools/bench/wm.py | awk '{print $3}'; }

# Doi den khi pipeline "bat kip": tuoi watermark < nguong (mac dinh 75 giay)
wait_fresh() {
  local thr=${1:-75} max=${2:-900} t0=$(date +%s) age
  while [ $(( $(date +%s) - t0 )) -lt "$max" ]; do
    age=$(wm_age); age=${age%.*}
    if [ -n "$age" ] && [ "$age" != "nan" ] && [ "$age" -lt "$thr" ]; then echo $(( $(date +%s) - t0 )); return; fi
    sleep 5
  done
  echo timeout
}

# Chon N giao dich da ket thuc (SUCCESS/FAILED) vua cap nhat trong <giay> gan nhat o Silver, in danh sach khoa cach nhau dau phay
recent_keys() { py -c "
import sys; sys.path.insert(0,'/opt/airflow/dags')
import pandas as pd
from pipeline_lib import store, recon
t=store.read(recon.T_TRANSFER,columns=['transaction_id','status','updated_at'])
t=t[t['status'].isin(['SUCCESS','FAILED']) & (t['updated_at'].map(store.to_utc) > pd.Timestamp.now(tz='UTC')-pd.Timedelta(seconds=$2))]
print(','.join(t.sample(min($1,len(t)),random_state=7)['transaction_id']))"; }

# So lan doi soat FAIL/PASS tu thoi diem ISO $1
runs_since() { py -c "
import sys; sys.path.insert(0,'/opt/airflow/dags')
import pandas as pd
from pipeline_lib import store, recon
r=store.read(recon.C_RUNS); r=r[r['run_at'].map(store.to_utc) >= pd.Timestamp('$1',tz='UTC')]
print(r['status'].value_counts().to_dict(), 'gold_publish:', int((store.read(recon.C_PUBLISH)['published_at'].map(store.to_utc) >= pd.Timestamp('$1',tz='UTC')).sum()))"; }
