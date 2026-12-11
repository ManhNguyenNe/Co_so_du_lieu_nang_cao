"""
Do do tre theo tung chang cho cac su kien CDC commit trong khoang [--since, --until) (UTC, ISO).

  Chang 1  commit PostgreSQL -> Kafka        : kafka_ts      - source_ts_ms   (Bronze)
  Chang 2  Kafka -> Bronze (Spark ghi)        : ingested_at   - kafka_ts       (Bronze)
  Chang 3  Bronze -> Silver (MERGE)           : silver_updated_at - ingested_at (Silver x Bronze theo khoa + LSN)
  Commit -> Silver                            : silver_updated_at - last_commit_ts
  Commit -> Gold cong bo                      : published_at dau tien co cutoff >= commit

  python latency.py --since 2026-12-10T17:00:00 --until 2026-12-10T17:05:00 --label baseline
Ket qua: JSON (in ra + ghi /opt/pipeline/tools/bench/out/latency_<label>.json) va CSV mau tho.
"""
import argparse, json, os, sys, warnings
sys.path.insert(0, "/opt/airflow/dags")
warnings.filterwarnings("ignore")
import numpy as np
import pandas as pd
from pipeline_lib import store, recon

OUT = "/opt/pipeline/tools/bench/out"
ap = argparse.ArgumentParser()
ap.add_argument("--since", required=True)
ap.add_argument("--until", required=True)
ap.add_argument("--label", required=True)
ap.add_argument("--no-gold", action="store_true")
a = ap.parse_args()
since, until = pd.Timestamp(a.since, tz="UTC"), pd.Timestamp(a.until, tz="UTC")
os.makedirs(OUT, exist_ok=True)

TABLES = {"transactions": ("fact_transfer", "transaction_id"),
          "ledger_entries": ("fact_ledger_entry", "entry_id"),
          "accounts": ("dim_account", "account_id")}


def pct(s: pd.Series) -> dict:
    s = s.dropna()
    if s.empty:
        return {"n": 0}
    return {"n": int(len(s)), "mean": round(float(s.mean()), 3), "p50": round(float(s.quantile(.5)), 3),
            "p95": round(float(s.quantile(.95)), 3), "p99": round(float(s.quantile(.99)), 3),
            "max": round(float(s.max()), 3)}


frames, silver_e2e = [], []
for src, (sil, key) in TABLES.items():
    days = [d.date().isoformat() for d in pd.date_range(since.normalize(), until.normalize())]
    b = store.read(store.path("bronze", src), filters=[("ingest_date", "in", days)],
                   columns=["msg_key", "source_lsn", "source_ts_ms", "kafka_ts", "ingested_at", "op"])
    if b.empty:
        continue
    b["commit"] = pd.to_datetime(b["source_ts_ms"], unit="ms", utc=True)
    b = b[(b["commit"] >= since) & (b["commit"] < until) & (b["op"] != "r")].copy()
    b["kafka_ts"] = b["kafka_ts"].map(store.to_utc)
    b["ingested_at"] = b["ingested_at"].map(store.to_utc)
    b["key"] = b["msg_key"].map(lambda k: str(json.loads(k)[key]))
    # su kien dau tien cua moi (khoa, LSN) - bo ban phat lai
    b = b.sort_values("ingested_at").drop_duplicates(["key", "source_lsn"])
    b["s1"] = (b["kafka_ts"] - b["commit"]).dt.total_seconds()
    b["s2"] = (b["ingested_at"] - b["kafka_ts"]).dt.total_seconds()
    s = store.read(store.path("silver", sil), columns=[key, "last_lsn", "last_commit_ts", "silver_updated_at"])
    s[key] = s[key].astype(str)
    s["silver_updated_at"] = s["silver_updated_at"].map(store.to_utc)
    s["last_commit_ts"] = s["last_commit_ts"].map(store.to_utc)
    m = b.merge(s, left_on=["key", "source_lsn"], right_on=[key, "last_lsn"], how="left")
    m["s3"] = (m["silver_updated_at"] - m["ingested_at"]).dt.total_seconds()
    m["e2e_silver"] = (m["silver_updated_at"] - m["commit"]).dt.total_seconds()
    m["table"] = src
    frames.append(m[["table", "key", "commit", "s1", "s2", "s3", "e2e_silver"]])

ev = pd.concat(frames, ignore_index=True)
res = {"label": a.label, "since": since.isoformat(), "until": until.isoformat(),
       "events": int(len(ev)), "by_table": ev["table"].value_counts().to_dict(),
       "stage1_commit_to_kafka_s": pct(ev["s1"]), "stage2_kafka_to_bronze_s": pct(ev["s2"]),
       "stage3_bronze_to_silver_s": pct(ev["s3"]), "e2e_commit_to_silver_s": pct(ev["e2e_silver"])}

if not a.no_gold:
    pub = store.read(recon.C_PUBLISH)
    pub = pub[pub["transfer_daily_version"].notna()].copy()
    tx = ev[ev["table"] == "transactions"].copy()
    if not pub.empty:
        pub["cutoff"] = pub["cutoff"].map(lambda t: store.to_utc(t).tz_convert(None))
        pub["published_at"] = pub["published_at"].map(lambda t: store.to_utc(t).tz_convert(None))
        pub = pub.sort_values("published_at")
        cut = pub["cutoff"].cummax().values          # moc cutoff da cong bo, tang dan theo thoi gian
        pa_ = pub["published_at"].values

        def first_pub(c):
            """Lan cong bo dau tien co cutoff >= thoi diem commit (giao dich da nam trong Gold da duyet)."""
            i = np.searchsorted(cut, np.datetime64(c.tz_convert(None)), side="left")
            return pd.Timestamp(pa_[i], tz="UTC") if i < len(pa_) else pd.NaT

        tx["gold"] = tx["commit"].map(first_pub)
        tx["e2e_gold"] = (tx["gold"] - tx["commit"]).dt.total_seconds()
        res["e2e_commit_to_gold_s"] = pct(tx["e2e_gold"])
        res["gold_covered"] = int(tx["e2e_gold"].notna().sum())
        ev = ev.merge(tx[["key", "commit", "e2e_gold"]], on=["key", "commit"], how="left")

ev.to_csv(f"{OUT}/latency_{a.label}.csv", index=False)
json.dump(res, open(f"{OUT}/latency_{a.label}.json", "w"), indent=2, default=str)
print(json.dumps(res, indent=2, default=str))
