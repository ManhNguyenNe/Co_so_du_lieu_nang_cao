"""In JSON lan doi soat gan nhat + cac sai lech cua no (+ doi chieu voi file loi da tiem neu co --fault).
  python last_run.py --fault d1 --label r_d1
"""
import argparse, json, os, sys, warnings
sys.path.insert(0, "/opt/airflow/dags")
warnings.filterwarnings("ignore")
from pipeline_lib import store, recon

OUT = "/opt/pipeline/tools/bench/out"
ap = argparse.ArgumentParser()
ap.add_argument("--fault")
ap.add_argument("--label")
a = ap.parse_args()
runs = store.read(recon.C_RUNS).sort_values("run_at")
lr = runs.iloc[-1]
d = store.read(recon.C_DIFFS)
d = d[d["run_id"] == lr["run_id"]]
r = {"run_id": lr["run_id"], "run_at": str(lr["run_at"]), "status": lr["status"], "is_full": bool(lr["is_full"]),
     "src": int(lr["transfer_src_count"]), "silver": int(lr["transfer_silver_count"]),
     "src_amount": str(lr["transfer_src_amount"]), "silver_amount": str(lr["transfer_silver_amount"]),
     "diff_count": int(lr["diff_count"]), "in_flight": int(lr["in_flight_count"]),
     "ledger_balanced": bool(lr["ledger_balanced"]), "late_new": int(lr["late_new"] or 0),
     "breaker": recon.breaker_state(),
     "diff_types": d["diff_type"].value_counts().to_dict(),
     "diff_keys": d["record_key"].tolist()}
if a.fault:
    f = json.load(open(f"{OUT}/fault_{a.fault}.json"))
    inj = [str(k) for k in f["keys"]]
    if f["table"] == "transactions":
        hit = [k for k in inj if k in set(d["record_key"])]
        r["injected"], r["detected"] = len(inj), len(hit)
    else:   # but toan: duoc phat hien o muc ngay (LEDGER_TOTAL_MISMATCH/IMBALANCE)
        r["injected"] = len(inj)
        r["detected"] = len(inj) if d["source_table"].eq("ledger_entries").any() else 0
    r["false_alarms"] = int((~d["record_key"].isin(inj)).sum()) if f["table"] == "transactions" else 0
    r["fault"] = f
if a.label:
    json.dump(r, open(f"{OUT}/run_{a.label}.json", "w"), indent=2, default=str)
print(json.dumps(r, default=str))
