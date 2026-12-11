"""
Xem / xuat noi dung cac bang Delta (file Parquet) trong volume delta-data.

  python view_delta.py list                                  # liet ke moi bang: version, so dong, so file, dung luong
  python view_delta.py files  silver/fact_transfer           # cac file .parquet cua phien ban hien tai
  python view_delta.py show   silver/fact_transfer --rows 20
  python view_delta.py show   gold/transfer_daily            # Gold: mac dinh doc PHIEN BAN DA DUYET (publish_pointer)
  python view_delta.py show   gold/transfer_daily --latest   # Gold: phien ban moi nhat (co the chua duyet)
  python view_delta.py show   silver/fact_transfer --where "status = 'FAILED'" --cols transaction_id,amount,status
  python view_delta.py history gold/transfer_daily           # lich su phien ban (time travel)
  python view_delta.py export gold                           # xuat CSV: 1 bang, 1 tang (bronze/silver/gold/_control) hoac all
  python view_delta.py export silver/fact_transfer --out /tmp/exports

Ten bang viet dang <tang>/<bang>, vi du bronze/transactions, silver/dim_account, gold/ledger_daily,
_control/recon_runs. CSV ghi UTF-8 co BOM de mo truc tiep bang Excel.
"""
import argparse
import warnings
import os
import sys

sys.path.insert(0, "/opt/airflow/dags")
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable

from pipeline_lib import store, recon

ROOT = store.ROOT
warnings.filterwarnings("ignore", category=DeprecationWarning)
LAYERS = ("bronze", "silver", "gold", "_control")
pd.set_option("display.width", 250)
pd.set_option("display.max_columns", 30)
pd.set_option("display.max_colwidth", 60)


def all_tables(layer=None):
    out = []
    for lay in ([layer] if layer else LAYERS):
        d = os.path.join(ROOT, lay)
        if not os.path.isdir(d):
            continue
        for name in sorted(os.listdir(d)):
            p = os.path.join(d, name)
            if os.path.isdir(p) and store.exists(p):
                out.append(f"{lay}/{name}")
    return out


def add_actions(dt) -> pd.DataFrame:
    """Danh sach file .parquet cua phien ban dang doc (deltalake tra ve bang arro3 -> chuyen qua pyarrow)."""
    return pa.table(dt.get_add_actions(flatten=True)).to_pandas()


def published_versions():
    """Phien ban Gold da duoc doi soat va cong bo gan nhat (None neu chua co)."""
    pub = store.read(recon.C_PUBLISH)
    if pub.empty:
        return None
    pub = pub[pub["transfer_daily_version"].notna()]
    if pub.empty:
        return None
    last = pub.sort_values("published_at").iloc[-1]
    return {"gold/transfer_daily": int(last["transfer_daily_version"]),
            "gold/ledger_daily": int(last["ledger_daily_version"]),
            "_published_at": last["published_at"], "_cutoff": last["cutoff"]}


def open_table(name, latest=False, version=None):
    p = store.path(*name.split("/"))
    if not store.exists(p):
        sys.exit(f"Khong co bang Delta: {name}. Chay 'list' de xem ten bang.")
    note = ""
    if version is None and name.startswith("gold/") and not latest:
        pv = published_versions()
        if pv is None:
            sys.exit("Gold chua co phien ban nao duoc cong bo (doi watermark vuot du lieu ~10 phut). "
                     "Dung --latest de xem ban moi nhat chua duyet.")
        version = pv[name]
        note = f"phien ban DA DUYET v{version} (cong bo {pv['_published_at']}, cutoff {pv['_cutoff']})"
    dt = DeltaTable(p, version=version) if version is not None else DeltaTable(p)
    return dt, note or f"phien ban v{dt.version()}"


def load(dt, where=None, cols=None):
    df = dt.to_pandas(columns=cols)
    if where:
        df = df.query(where.replace(" = ", " == "), engine="python")
    return df


def cmd_list(_):
    rows = []
    for name in all_tables():
        dt = DeltaTable(store.path(*name.split("/")))
        files = dt.file_uris()
        size = int(add_actions(dt)["size_bytes"].sum()) if files else 0
        rows.append({"bang": name, "version": dt.version(), "so_dong": len(dt.to_pandas(columns=[dt.schema().fields[0].name])),
                     "so_file_parquet": len(files), "dung_luong_KB": round(size / 1024, 1),
                     "phan_vung": ",".join(dt.metadata().partition_columns) or "-"})
    print(pd.DataFrame(rows).to_string(index=False))
    pv = published_versions()
    if pv:
        print(f"\nGold da duyet: transfer_daily v{pv['gold/transfer_daily']}, ledger_daily v{pv['gold/ledger_daily']} "
              f"(cutoff {pv['_cutoff']})")


def cmd_files(a):
    dt, note = open_table(a.table, a.latest, a.version)
    print(f"{a.table} - {note}")
    acts = add_actions(dt)
    print(acts[["path", "size_bytes", "num_records"]].to_string(index=False))


def cmd_show(a):
    dt, note = open_table(a.table, a.latest, a.version)
    df = load(dt, a.where, a.cols.split(",") if a.cols else None)
    print(f"=== {a.table} - {note} - {len(df)} dong ===")
    if "msg_value" in df.columns and not a.full:
        df = df.assign(msg_value=df["msg_value"].str.slice(0, 60) + "...")
    print(df.head(a.rows).to_string(index=False) if not df.empty else "(trong)")
    if len(df) > a.rows:
        print(f"... (hien {a.rows}/{len(df)} dong, dung --rows de xem them)")


def cmd_history(a):
    dt = DeltaTable(store.path(*a.table.split("/")))
    h = pd.DataFrame(dt.history())
    keep = [c for c in ("version", "timestamp", "operation", "operationParameters", "operationMetrics") if c in h.columns]
    if "timestamp" in h.columns:
        h["timestamp"] = pd.to_datetime(h["timestamp"], unit="ms", utc=True)
    print(h[keep].head(a.rows).to_string(index=False))


def cmd_export(a):
    target = a.target.strip("/")
    names = all_tables() if target == "all" else all_tables(target) if target in LAYERS else [target]
    os.makedirs(a.out, exist_ok=True)
    for name in names:
        dt, note = open_table(name, a.latest)
        df = load(dt)
        for c in df.select_dtypes(include=["datetimetz"]).columns:
            df[c] = df[c].dt.tz_convert("UTC").dt.tz_localize(None)
        f = os.path.join(a.out, name.replace("/", "__").lstrip("_") + ".csv")
        df.to_csv(f, index=False, encoding="utf-8-sig")
        print(f"{name:32s} {len(df):7d} dong -> {f}  ({note})")


ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
sub = ap.add_subparsers(dest="cmd", required=True)
sub.add_parser("list")
for c in ("files", "show", "history"):
    s = sub.add_parser(c)
    s.add_argument("table")
    s.add_argument("--rows", type=int, default=20)
    s.add_argument("--version", type=int)
    s.add_argument("--latest", action="store_true")
    s.add_argument("--where")
    s.add_argument("--cols")
    s.add_argument("--full", action="store_true", help="khong cat cot msg_value cua Bronze")
e = sub.add_parser("export")
e.add_argument("target", help="<tang>/<bang>, bronze | silver | gold | _control, hoac all")
e.add_argument("--out", default="/tmp/exports")
e.add_argument("--latest", action="store_true")
args = ap.parse_args()
{"list": cmd_list, "files": cmd_files, "show": cmd_show, "history": cmd_history, "export": cmd_export}[args.cmd](args)
