"""In 1 dong: <epoch_now> <epoch max_commit_ts cua watermark> <do tuoi giay> - dung de do RTO."""
import sys, time, warnings
sys.path.insert(0, "/opt/airflow/dags")
warnings.filterwarnings("ignore")
from pipeline_lib import store, recon
wm = store.read(recon.C_WM)
now = time.time()
if wm.empty:
    print(f"{now:.1f} nan nan")
else:
    m = store.to_utc(wm["max_commit_ts"].iloc[0]).timestamp()
    print(f"{now:.1f} {m:.1f} {now - m:.1f}")
