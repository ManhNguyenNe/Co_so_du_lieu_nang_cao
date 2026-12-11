"""
Anh chup trang thai de so sanh truoc/sau mot kich ban: so dong + tong tien Bronze/Silver/nguon,
watermark, breaker, lan doi soat gan nhat, Gold da cong bo.
  python snapshot.py --label truoc_trung_lap
"""
import argparse, json, os, sys, warnings
sys.path.insert(0, "/opt/airflow/dags")
warnings.filterwarnings("ignore")
import pandas as pd
from deltalake import DeltaTable
from pipeline_lib import store, recon, source

ap = argparse.ArgumentParser()
ap.add_argument("--label", required=True)
a = ap.parse_args()
OUT = "/opt/pipeline/tools/bench/out"
os.makedirs(OUT, exist_ok=True)

r = {"label": a.label, "at": pd.Timestamp.now(tz="UTC").isoformat()}
for t in ("transactions", "ledger_entries", "accounts"):
    r[f"bronze_{t}"] = len(store.read(store.path("bronze", t), columns=["kafka_offset"]))
tr = store.read(recon.T_TRANSFER)
tr = tr[~tr["is_deleted"].astype(bool)]
le = store.read(recon.T_LEDGER)
r["silver_transfer"] = len(tr)
r["silver_transfer_amount"] = str(tr["amount"].map(float).sum())
r["silver_transfer_by_status"] = tr["status"].value_counts().to_dict()
r["silver_ledger"] = len(le)
r["silver_account"] = len(store.read(recon.T_ACCOUNT, columns=["account_id"]))
with source.connect() as c:
    q = source.query(c, """SELECT (SELECT count(*) FROM transactions) tx, (SELECT sum(amount) FROM transactions) amt,
                                  (SELECT count(*) FROM ledger_entries) le, (SELECT count(*) FROM accounts) acc""")
r["source_transfer"], r["source_transfer_amount"] = int(q["tx"][0]), str(float(q["amt"][0] or 0))
r["source_ledger"], r["source_account"] = int(q["le"][0]), int(q["acc"][0])
wm = store.read(recon.C_WM)
r["watermark_max_commit"] = str(wm["max_commit_ts"].iloc[0]) if not wm.empty else None
r["breaker"] = recon.breaker_state()
runs = store.read(recon.C_RUNS).sort_values("run_at")
if not runs.empty:
    lr = runs.iloc[-1]
    r["last_run"] = {k: str(lr[k]) for k in ("run_at", "cutoff", "status", "transfer_src_count",
                                             "transfer_silver_count", "diff_count", "in_flight_count", "message")}
pub = store.read(recon.C_PUBLISH)
pub = pub[pub["transfer_daily_version"].notna()].sort_values("published_at")
if not pub.empty:
    lp = pub.iloc[-1]
    r["gold_version"] = int(lp["transfer_daily_version"])
    g = DeltaTable(recon.G_TRANSFER, version=int(lp["transfer_daily_version"])).to_pandas()
    r["gold_txn_count"] = int(g["txn_count"].sum())
    r["gold_total_amount"] = str(g["total_amount"].map(float).sum())
    gl = DeltaTable(recon.G_LEDGER, version=int(lp["ledger_daily_version"])).to_pandas()
    r["gold_ledger_imbalance"] = str(gl["imbalance"].map(float).sum())
r["late_records"] = len(store.read(recon.C_LATE, columns=["record_key"]))
r["quarantine"] = len(store.read(recon.C_QUAR, columns=["record_key"]))
json.dump(r, open(f"{OUT}/snapshot_{a.label}.json", "w"), indent=2, default=str)
print(json.dumps(r, indent=2, default=str))
