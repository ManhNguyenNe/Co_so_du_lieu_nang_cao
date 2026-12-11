"""
Gia lap su co mat du lieu de kiem thu Circuit Breaker:
xoa ngau nhien N dong khoi Silver fact_transfer (chi dung trong moi truong thu nghiem).

  python inject_fault.py --rows 5
"""
import argparse, random, sys
sys.path.insert(0, "/opt/airflow/dags")
from deltalake import DeltaTable
from pipeline_lib import recon

ap = argparse.ArgumentParser()
ap.add_argument("--rows", type=int, default=5)
args = ap.parse_args()

dt = DeltaTable(recon.T_TRANSFER)
ids = dt.to_pandas(columns=["transaction_id", "status"])
ids = ids[ids["status"] == "SUCCESS"]["transaction_id"].tolist()
victims = random.sample(ids, min(args.rows, len(ids)))
pred = "transaction_id IN (" + ", ".join(f"'{v}'" for v in victims) + ")"
dt.delete(pred)
print(f"Da xoa {len(victims)} giao dich khoi Silver: {victims}")
