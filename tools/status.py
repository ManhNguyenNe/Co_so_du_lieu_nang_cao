"""In nhanh trang thai pipeline: watermark, Silver, doi soat, circuit breaker, Gold da cong bo."""
import sys
sys.path.insert(0, "/opt/airflow/dags")
import pandas as pd
from deltalake import DeltaTable
from pipeline_lib import store, recon

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)

def show(title, df):
    print(f"\n=== {title} ===")
    print(df.to_string(index=False) if not df.empty else "(trong)")

wm = store.read(recon.C_WM)
show("Watermark", wm)
for t in ("fact_transfer", "fact_ledger_entry", "dim_account"):
    p = store.path("silver", t)
    print(f"Silver {t}: {len(store.read(p)) if store.exists(p) else 0} dong")
show("5 lan doi soat gan nhat", store.read(recon.C_RUNS).sort_values("run_at").tail(5)[
    ["run_at", "cutoff", "status", "transfer_src_count", "transfer_silver_count", "diff_count",
     "in_flight_count", "ledger_balanced", "message"]] if store.exists(recon.C_RUNS) else pd.DataFrame())
show("Circuit breaker (lich su)", store.read(recon.C_BREAKER).sort_values("changed_at").tail(5)
     if store.exists(recon.C_BREAKER) else pd.DataFrame())
print("\nTrang thai hien tai:", recon.breaker_state())

pub = store.read(recon.C_PUBLISH)
if not pub.empty:
    pub = pub[pub["transfer_daily_version"].notna()]
if pub.empty:
    print("\nChua co phien ban Gold nao duoc cong bo.")
else:
    last = pub.sort_values("published_at").iloc[-1]
    print(f"\nGold cong bo luc {last['published_at']} (cutoff {last['cutoff']}), "
          f"version transfer_daily={last['transfer_daily_version']}")
    g = DeltaTable(recon.G_TRANSFER, version=int(last["transfer_daily_version"])).to_pandas()
    show("Gold transfer_daily (phien ban da duyet)", g.sort_values(["created_date", "branch_id", "status"]))
    gl = DeltaTable(recon.G_LEDGER, version=int(last["ledger_daily_version"])).to_pandas()
    show("Gold ledger_daily (phien ban da duyet)", gl)

diffs = store.read(recon.C_DIFFS)
if not diffs.empty:
    show("10 sai lech gan nhat", diffs.sort_values("detected_at").tail(10)[
        ["detected_at", "source_table", "record_key", "diff_type", "dq_reason"]])
