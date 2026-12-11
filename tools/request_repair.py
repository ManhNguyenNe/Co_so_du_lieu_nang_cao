"""
Buoc 1 khoi phuc: tao yeu cau sua tu ket qua doi soat FAIL gan nhat.
Ghi /data/delta/_control/repair_request.json de job Spark repair_from_bronze.py doc.

  python request_repair.py              # lay tu lan doi soat FAIL gan nhat
  python request_repair.py --run-id ab12cd34ef56
"""
import argparse, json, sys
sys.path.insert(0, "/opt/airflow/dags")
import pandas as pd
from pipeline_lib import store, recon

ap = argparse.ArgumentParser()
ap.add_argument("--run-id")
args = ap.parse_args()

runs = store.read(recon.C_RUNS)
fails = runs[runs["status"] == "FAIL"].sort_values("run_at")
if fails.empty:
    sys.exit("Khong co lan doi soat FAIL nao.")
run_id = args.run_id or fails.iloc[-1]["run_id"]

d = store.read(recon.C_DIFFS)
d = d[d["run_id"] == run_id]
req = {"run_id": run_id, "created_at": pd.Timestamp.now(tz="UTC").isoformat(),
       "keys": {"transactions": [], "accounts": [], "ledger_entries": []}, "ledger_dates": []}
for r in d.itertuples(index=False):
    if r.source_table == "ledger_entries":
        req["ledger_dates"].append(r.record_key.split("/")[0])      # "YYYY-MM-DD/D" hoac "YYYY-MM-DD"
    elif r.dq_reason is None or pd.isna(r.dq_reason):              # ban ghi bi cach ly thi phai sua o nguon
        req["keys"][r.source_table].append(r.record_key)
req["ledger_dates"] = sorted(set(req["ledger_dates"]))
for k in req["keys"]:
    req["keys"][k] = sorted(set(req["keys"][k]))

path = store.path("_control", "repair_request.json")
json.dump(req, open(path, "w"), indent=2)
print(f"Da tao yeu cau sua tu run {run_id}: "
      f"{ {k: len(v) for k, v in req['keys'].items()} }, ledger_dates={req['ledger_dates']}")
print("Buoc tiep theo: docker exec spark /opt/pipeline/spark/repair.sh")
