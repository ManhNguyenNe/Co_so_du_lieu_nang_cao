"""
Tiem loi vao Silver de kiem thu engine doi soat (CHI dung trong moi truong thu nghiem, chay bang root).
Chi chon ban ghi da nam truoc cutoff hien tai (de lan doi soat ke tiep chac chan xet toi).

  python fault.py delete     --n 5     --label d1        # xoa giao dich       -> MISSING_IN_SILVER
  python fault.py amount     --n 3     --label a1        # sua so tien         -> AMOUNT_MISMATCH
  python fault.py status     --n 3     --label s1        # doi SUCCESS->FAILED -> STATUS_MISMATCH
  python fault.py compensate --amount 1000000 --label c1 # +X 1 giao dich, -X 1 giao dich (tong khong doi)
  python fault.py ledger     --n 2     --label l1        # xoa but toan        -> lech tong so cai / No != Co
  python fault.py delete-keys --keys TX1,TX2 --label k1  # xoa dung cac khoa chi dinh
"""
import argparse, json, os, random, sys, warnings
sys.path.insert(0, "/opt/airflow/dags")
warnings.filterwarnings("ignore")
from decimal import Decimal
import pandas as pd
from deltalake import DeltaTable
from pipeline_lib import store, recon

OUT = "/opt/pipeline/tools/bench/out"
ap = argparse.ArgumentParser()
ap.add_argument("mode", choices=["delete", "amount", "status", "compensate", "ledger", "delete-keys"])
ap.add_argument("--n", type=int, default=1)
ap.add_argument("--amount", type=int, default=1_000_000)
ap.add_argument("--keys", default="")
ap.add_argument("--label", required=True)
ap.add_argument("--seed", type=int)
a = ap.parse_args()
rnd = random.Random(a.seed)
cutoff = recon.current_cutoff()
ids = lambda v: ", ".join(f"'{x}'" for x in v)


def eligible_tx(status="SUCCESS", min_amount=None):
    t = store.read(recon.T_TRANSFER, columns=["transaction_id", "status", "amount", "updated_at", "is_deleted"])
    t = t[(~t["is_deleted"].astype(bool)) & (t["status"] == status) &
          (t["updated_at"].map(store.to_utc) <= cutoff - pd.Timedelta(seconds=30))]
    if min_amount is not None:
        t = t[t["amount"].map(Decimal) > Decimal(min_amount)]
    return t


dt = DeltaTable(recon.T_TRANSFER)
out = {"label": a.label, "mode": a.mode, "cutoff": str(cutoff), "at": pd.Timestamp.now(tz="UTC").isoformat()}
if a.mode in ("delete", "delete-keys"):
    victims = [k for k in a.keys.split(",") if k] if a.mode == "delete-keys" else \
        rnd.sample(eligible_tx()["transaction_id"].tolist(), a.n)
    dt.delete(f"transaction_id IN ({ids(victims)})")
    out.update(table="transactions", keys=victims, expected_diff="MISSING_IN_SILVER")
elif a.mode in ("amount", "compensate"):
    pool = eligible_tx(min_amount=a.amount)
    if a.mode == "amount":
        rows = pool.sample(a.n, random_state=rnd.randint(0, 10**6))
        deltas = [a.amount] * a.n
    else:
        rows = pool.sample(2, random_state=rnd.randint(0, 10**6))
        deltas = [a.amount, -a.amount]
    changes = []
    for (_, r), d in zip(rows.iterrows(), deltas):
        new = Decimal(r["amount"]) + Decimal(d)
        dt.update(updates={"amount": f"CAST('{new:.2f}' AS DECIMAL(18,2))"},
                  predicate=f"transaction_id = '{r['transaction_id']}'")
        dt = DeltaTable(recon.T_TRANSFER)
        changes.append({"key": r["transaction_id"], "old": f"{Decimal(r['amount']):.2f}", "new": f"{new:.2f}"})
    out.update(table="transactions", keys=[c["key"] for c in changes], changes=changes,
               sum_delta=str(sum(deltas)), expected_diff="AMOUNT_MISMATCH")
elif a.mode == "status":
    victims = rnd.sample(eligible_tx()["transaction_id"].tolist(), a.n)
    dt.update(updates={"status": "'FAILED'"}, predicate=f"transaction_id IN ({ids(victims)})")
    out.update(table="transactions", keys=victims, expected_diff="STATUS_MISMATCH")
elif a.mode == "ledger":
    le = DeltaTable(recon.T_LEDGER)
    p = le.to_pandas(columns=["entry_id", "transaction_id", "entry_type", "created_at", "is_deleted"])
    p = p[(~p["is_deleted"].astype(bool)) &
          (p["created_at"].map(store.to_utc) <= cutoff - pd.Timedelta(seconds=30))]
    victims = [int(x) for x in rnd.sample(p["entry_id"].tolist(), a.n)]
    le.delete(f"entry_id IN ({', '.join(map(str, victims))})")
    out.update(table="ledger_entries", keys=victims, expected_diff="LEDGER_TOTAL_MISMATCH")

os.makedirs(OUT, exist_ok=True)
json.dump(out, open(f"{OUT}/fault_{a.label}.json", "w"), indent=2, default=str)
print(json.dumps(out, default=str))
