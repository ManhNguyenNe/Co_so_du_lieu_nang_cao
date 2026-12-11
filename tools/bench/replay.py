"""
Lay lai ban tin CDC goc tu Bronze va xuat thanh file "key<TAB>value" de day nguoc vao Kafka
(gia lap ban tin bi gui lap hoac den tre). Dung kem experiments/replay_to_kafka.sh.

  python replay.py recent --table transactions --n 300 --label dup1     # N su kien moi nhat
  python replay.py keys   --table transactions --keys TX1,TX2 --label late1  # moi su kien cua cac khoa
"""
import argparse, json, os, sys, warnings
sys.path.insert(0, "/opt/airflow/dags")
warnings.filterwarnings("ignore")
from pipeline_lib import store

OUT = "/opt/pipeline/tools/bench/out"
KEY = {"transactions": "transaction_id", "ledger_entries": "entry_id", "accounts": "account_id"}
ap = argparse.ArgumentParser()
ap.add_argument("mode", choices=["recent", "oldest", "keys"])
ap.add_argument("--table", default="transactions")
ap.add_argument("--n", type=int, default=100)
ap.add_argument("--keys", default="")
ap.add_argument("--label", required=True)
a = ap.parse_args()

b = store.read(store.path("bronze", a.table),
               columns=["msg_key", "msg_value", "source_lsn", "kafka_partition", "kafka_offset", "ingested_at", "op"])
b = b[b["op"] != "r"].drop_duplicates(["msg_key", "source_lsn"])
if a.mode == "recent":
    sel = b.sort_values("source_lsn").tail(a.n)
elif a.mode == "oldest":
    sel = b.sort_values("source_lsn").head(a.n)
else:
    keys = set(a.keys.split(","))
    sel = b[b["msg_key"].map(lambda k: str(json.loads(k)[KEY[a.table]]) in keys)].sort_values("source_lsn")
os.makedirs(OUT, exist_ok=True)
f = f"{OUT}/replay_{a.label}.txt"
with open(f, "w", newline="\n") as fh:
    for k, v in zip(sel["msg_key"], sel["msg_value"]):
        fh.write(f"{k}\t{v}\n")
print(json.dumps({"label": a.label, "table": a.table, "events": int(len(sel)), "file": f,
                  "lsn_min": int(sel["source_lsn"].min()), "lsn_max": int(sel["source_lsn"].max())}))
