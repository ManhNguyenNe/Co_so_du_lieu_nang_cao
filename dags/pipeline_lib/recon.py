"""
Engine doi soat 3 tang, Circuit Breaker va dung tang Gold.

Moc doi soat (cutoff) = watermark do Spark ghi o _control/watermark.
Chi so sanh cac ban ghi co updated_at <= cutoff o ca hai phia; ban ghi
cap nhat sau cutoff la "dang bay" (in-flight) va se duoc kiem o lan sau.

Doi soat phan cap:
  1. Tong hop theo (ngay, gio, trang thai): so luong + tong tien.
  2. Chi nhung "o" lech moi doi chieu tung ma giao dich (ID-level).
"""
import json
import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pandas as pd
import pyarrow as pa

from . import source, store

T_TRANSFER = store.path("silver", "fact_transfer")
T_LEDGER = store.path("silver", "fact_ledger_entry")
T_ACCOUNT = store.path("silver", "dim_account")
C_WM = store.path("_control", "watermark")
C_RUNS = store.path("_control", "recon_runs")
C_DIFFS = store.path("_control", "recon_diffs")
C_BREAKER = store.path("_control", "circuit_breaker")
C_PUBLISH = store.path("_control", "publish_pointer")
C_QUAR = store.path("_control", "quarantine")
C_LATE = store.path("_control", "late_records")
G_TRANSFER = store.path("gold", "transfer_daily")
G_LEDGER = store.path("gold", "ledger_daily")

TS = pa.timestamp("us", tz="UTC")
MONEY = pa.decimal128(20, 2)
ZERO = Decimal("0")

RUNS_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("run_at", TS), ("cutoff", TS), ("prev_cutoff", TS),
    ("scope_dates", pa.string()), ("status", pa.string()),
    ("transfer_src_count", pa.int64()), ("transfer_silver_count", pa.int64()),
    ("transfer_src_amount", MONEY), ("transfer_silver_amount", MONEY),
    ("diff_count", pa.int64()), ("in_flight_count", pa.int64()),
    ("ledger_balanced", pa.bool_()), ("quarantine_new", pa.int64()), ("late_new", pa.int64()),
    ("message", pa.string()), ("is_full", pa.bool_()),
])
DIFF_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("source_table", pa.string()), ("record_key", pa.string()),
    ("diff_type", pa.string()), ("source_value", pa.string()), ("silver_value", pa.string()),
    ("dq_reason", pa.string()), ("detected_at", TS),
])
BREAKER_SCHEMA = pa.schema([
    ("changed_at", TS), ("state", pa.string()), ("reason", pa.string()),
    ("run_id", pa.string()), ("changed_by", pa.string()),
])
PUBLISH_SCHEMA = pa.schema([
    ("published_at", TS), ("run_id", pa.string()), ("cutoff", TS), ("scope_dates", pa.string()),
    ("transfer_daily_version", pa.int64()), ("ledger_daily_version", pa.int64()),
    ("status", pa.string()),
])
GOLD_TRANSFER_SCHEMA = pa.schema([
    ("created_date", pa.date32()), ("branch_id", pa.string()), ("status", pa.string()),
    ("txn_count", pa.int64()), ("total_amount", MONEY), ("as_of_cutoff", TS), ("built_at", TS),
])
GOLD_LEDGER_SCHEMA = pa.schema([
    ("created_date", pa.date32()), ("entry_count", pa.int64()), ("total_debit", MONEY),
    ("total_credit", MONEY), ("imbalance", MONEY), ("as_of_cutoff", TS), ("built_at", TS),
])


def now() -> pd.Timestamp:
    return pd.Timestamp.now(tz="UTC")


def day_starts(dates):
    """Moc 00:00 UTC cua tung ngay -> loc created_at theo khoang nua mo [d, d+1)."""
    return [datetime.combine(d, time(0), tzinfo=timezone.utc) for d in dates]


def dsum(s) -> Decimal:
    return sum((Decimal(x) for x in s if x is not None), ZERO)


# ======================================================================== trang thai
def current_cutoff():
    wm = store.read(C_WM)
    return None if wm.empty else store.to_utc(wm["watermark"].iloc[0])


def last_run():
    runs = store.read(C_RUNS)
    return None if runs.empty else runs.sort_values("run_at").iloc[-1].to_dict()


def breaker_state() -> str:
    b = store.read(C_BREAKER)
    return "CLOSED" if b.empty else b.sort_values("changed_at").iloc[-1]["state"]


def set_breaker(state: str, reason: str, run_id: str = None, changed_by: str = "airflow"):
    store.append(C_BREAKER, pd.DataFrame([{
        "changed_at": now(), "state": state, "reason": reason,
        "run_id": run_id, "changed_by": changed_by}]), BREAKER_SCHEMA)


# ======================================================================== lap ke hoach
FULL_EVERY_HOURS = 24


def last_full_run_at():
    runs = store.read(C_RUNS)
    if runs.empty or "is_full" not in runs.columns:
        return None
    full = runs[runs["is_full"].fillna(False).astype(bool)]
    return None if full.empty else store.to_utc(full["run_at"].max())


def silver_dates() -> set:
    """Moi ngay dang co du lieu o Silver (de bat ca ban ghi THUA o ngay nguon khong co)."""
    out = set()
    for p in (T_TRANSFER, T_LEDGER):
        if store.exists(p):
            d = store.read(p, columns=["created_date"])
            out |= {x.isoformat() for x in d["created_date"].dropna().unique()}
    return out


def plan(full: bool = False):
    cutoff = current_cutoff()
    if cutoff is None:
        return {"skip": True, "reason": "Chua co watermark (Spark chua xu ly batch nao)"}

    last_full = last_full_run_at()
    auto_full = last_full is None or (now() - last_full) >= pd.Timedelta(hours=FULL_EVERY_HOURS)
    full = full or auto_full

    lr = last_run()
    prev = store.to_utc(lr["cutoff"]) if lr else None
    prev_run_at = store.to_utc(lr["run_at"]) if lr else None
    state = breaker_state()

    late = store.read(C_LATE)
    if prev_run_at is not None and not late.empty:
        late = late[late["ingested_at"].map(store.to_utc) > prev_run_at]
    late_dates = sorted({d.isoformat() for d in late["commit_date"]}) if not late.empty else []

    if not full and prev is not None and cutoff <= prev and not late_dates and state != "HALF_OPEN":
        return {"skip": True, "reason": f"Watermark chua tien (cutoff={cutoff})"}

    with source.connect() as conn:
        if full or prev is None:
            q = """SELECT DISTINCT (created_at AT TIME ZONE 'UTC')::date AS d FROM transactions
                     WHERE updated_at <= %(c)s
                   UNION SELECT DISTINCT (created_at AT TIME ZONE 'UTC')::date FROM ledger_entries
                     WHERE created_at <= %(c)s"""
            params = {"c": cutoff}
        else:
            q = """SELECT DISTINCT (created_at AT TIME ZONE 'UTC')::date AS d FROM transactions
                     WHERE updated_at > %(p)s AND updated_at <= %(c)s
                   UNION SELECT DISTINCT (created_at AT TIME ZONE 'UTC')::date FROM ledger_entries
                     WHERE created_at > %(p)s AND created_at <= %(c)s"""
            params = {"p": prev, "c": cutoff}
        dates = {d.isoformat() for d in source.query(conn, q, params)["d"]}

    dates |= set(late_dates)
    if full:
        dates |= silver_dates()
    if state == "HALF_OPEN" and lr is not None:
        dates |= set(json.loads(lr["scope_dates"]))

    return {
        "skip": False, "cutoff": cutoff.isoformat(),
        "prev_cutoff": prev.isoformat() if prev is not None else None,
        "prev_run_at": prev_run_at.isoformat() if prev_run_at is not None else None,
        "dates": sorted(dates), "full": full, "late_new": int(len(late)),
        "breaker_state": state,
    }


# ======================================================================== doi soat
def _diff(table, key, kind, src=None, sil=None, reason=None):
    return {"source_table": table, "record_key": key, "diff_type": kind,
            "source_value": None if src is None else json.dumps(src, default=str),
            "silver_value": None if sil is None else json.dumps(sil, default=str),
            "dq_reason": reason}


def _quarantine_reasons(table: str) -> dict:
    q = store.read(C_QUAR, columns=["source_table", "record_key", "dq_reason"])
    if q.empty:
        return {}
    q = q[q["source_table"] == table]
    return {json.loads(k).popitem()[1]: r for k, r in zip(q["record_key"], q["dq_reason"])}


def _reconcile_transfers(conn, dates, cutoff, diffs):
    src = source.query(conn, """
        SELECT (t.created_at AT TIME ZONE 'UTC')::date AS d,
               EXTRACT(HOUR FROM t.created_at AT TIME ZONE 'UTC')::int AS h, t.status,
               count(*) AS n, sum(t.amount) AS amt
        FROM unnest(%(starts)s::timestamptz[]) AS r(s)
        JOIN transactions t ON t.created_at >= r.s AND t.created_at < r.s + interval '1 day'
        WHERE t.updated_at <= %(c)s
        GROUP BY 1, 2, 3""", {"starts": day_starts(dates), "c": cutoff})

    sil_all = store.read(T_TRANSFER, filters=[("created_date", "in", dates)])
    if sil_all.empty:
        sil_all = pd.DataFrame(columns=["transaction_id", "created_date", "created_at", "updated_at",
                                        "status", "amount", "is_deleted"])
    sil_all["updated_at"] = pd.to_datetime(sil_all["updated_at"], utc=True)
    sil_all["created_at"] = pd.to_datetime(sil_all["created_at"], utc=True)
    vis = sil_all[(~sil_all["is_deleted"].astype(bool)) & (sil_all["updated_at"] <= cutoff)].copy()
    vis["d"] = vis["created_at"].dt.date
    vis["h"] = vis["created_at"].dt.hour
    sil = (vis.groupby(["d", "h", "status"])
           .agg(n=("transaction_id", "size"), amt=("amount", dsum)).reset_index())

    m = src.merge(sil, on=["d", "h", "status"], how="outer", suffixes=("_src", "_sil"))
    m["n_src"] = m["n_src"].fillna(0).astype(int)
    m["n_sil"] = m["n_sil"].fillna(0).astype(int)
    m["amt_src"] = m["amt_src"].map(lambda x: ZERO if pd.isna(x) else Decimal(x))
    m["amt_sil"] = m["amt_sil"].map(lambda x: ZERO if pd.isna(x) else Decimal(x))
    bad_buckets = m[(m["n_src"] != m["n_sil"]) | (m["amt_src"] != m["amt_sil"])][["d", "h"]].drop_duplicates()

    totals = {"src_count": int(m["n_src"].sum()), "sil_count": int(m["n_sil"].sum()),
              "src_amount": dsum(m["amt_src"]), "sil_amount": dsum(m["amt_sil"])}
    in_flight = 0
    if bad_buckets.empty:
        return totals, in_flight

    # --- Doi chieu tung ma trong cac o bi lech
    reasons = _quarantine_reasons("transactions")
    for d, h in bad_buckets.itertuples(index=False):
        s_ids = source.query(conn, """
            SELECT transaction_id, status, amount, updated_at FROM transactions
            WHERE created_at >= %(hs)s AND created_at < %(hs)s + interval '1 hour'""",
            {"hs": datetime.combine(d, time(int(h)), tzinfo=timezone.utc)}).set_index("transaction_id")
        b = sil_all[(sil_all["created_at"].dt.date == d) & (sil_all["created_at"].dt.hour == h)]
        b = b.set_index("transaction_id")
        for tid in set(s_ids.index) | set(b.index):
            s = s_ids.loc[tid] if tid in s_ids.index else None
            t = b.loc[tid] if tid in b.index else None
            s_upd = None if s is None else store.to_utc(s["updated_at"])
            t_upd = None if t is None else store.to_utc(t["updated_at"])
            if (s_upd is not None and s_upd > cutoff) or (t_upd is not None and t_upd > cutoff):
                in_flight += 1
                continue
            t_live = t is not None and not bool(t["is_deleted"])
            sv = None if s is None else {"status": s["status"], "amount": str(s["amount"])}
            tv = None if t is None else {"status": t["status"], "amount": str(t["amount"]),
                                         "is_deleted": bool(t["is_deleted"])}
            if s is not None and not t_live:
                diffs.append(_diff("transactions", tid, "MISSING_IN_SILVER", sv, tv, reasons.get(tid)))
            elif s is None and t_live:
                diffs.append(_diff("transactions", tid, "EXTRA_IN_SILVER", None, tv))
            elif s is not None and t_live:
                if s["status"] != t["status"]:
                    diffs.append(_diff("transactions", tid, "STATUS_MISMATCH", sv, tv))
                elif Decimal(s["amount"]) != Decimal(t["amount"]):
                    diffs.append(_diff("transactions", tid, "AMOUNT_MISMATCH", sv, tv))
    return totals, in_flight


def _reconcile_ledger(conn, dates, cutoff, diffs):
    src = source.query(conn, """
        SELECT (l.created_at AT TIME ZONE 'UTC')::date AS d, l.entry_type,
               count(*) AS n, sum(l.amount) AS amt
        FROM unnest(%(starts)s::timestamptz[]) AS r(s)
        JOIN ledger_entries l ON l.created_at >= r.s AND l.created_at < r.s + interval '1 day'
        WHERE l.created_at <= %(c)s
        GROUP BY 1, 2""", {"starts": day_starts(dates), "c": cutoff})
    sil = store.read(T_LEDGER, filters=[("created_date", "in", dates)])
    balanced = True
    if not sil.empty:
        sil["created_at"] = pd.to_datetime(sil["created_at"], utc=True)
        sil = sil[(~sil["is_deleted"].astype(bool)) & (sil["created_at"] <= cutoff)].copy()
        sil["d"] = sil["created_at"].dt.date
    agg = (sil.groupby(["d", "entry_type"]).agg(n=("entry_id", "size"), amt=("amount", dsum)).reset_index()
           if not sil.empty else pd.DataFrame(columns=["d", "entry_type", "n", "amt"]))

    m = src.merge(agg, on=["d", "entry_type"], how="outer", suffixes=("_src", "_sil"))
    for r in m.itertuples(index=False):
        n_src = 0 if pd.isna(r.n_src) else int(r.n_src)
        n_sil = 0 if pd.isna(r.n_sil) else int(r.n_sil)
        a_src = ZERO if pd.isna(r.amt_src) else Decimal(r.amt_src)
        a_sil = ZERO if pd.isna(r.amt_sil) else Decimal(r.amt_sil)
        if n_src != n_sil or a_src != a_sil:
            diffs.append(_diff("ledger_entries", f"{r.d}/{r.entry_type}", "LEDGER_TOTAL_MISMATCH",
                               {"count": n_src, "amount": str(a_src)},
                               {"count": n_sil, "amount": str(a_sil)}))
    # Bat bien ke toan tren Silver: tong No = tong Co theo ngay
    for d, g in agg.groupby("d"):
        debit = dsum(g.loc[g["entry_type"] == "D", "amt"])
        credit = dsum(g.loc[g["entry_type"] == "C", "amt"])
        if debit != credit:
            balanced = False
            diffs.append(_diff("ledger_entries", str(d), "LEDGER_IMBALANCE", None,
                               {"debit": str(debit), "credit": str(credit)}))
    return balanced


def _reconcile_accounts(conn, cutoff, diffs):
    src = source.query(conn, "SELECT account_id, balance, status, updated_at FROM accounts").set_index("account_id")
    sil = store.read(T_ACCOUNT)
    sil = sil.set_index("account_id") if not sil.empty else pd.DataFrame()
    in_flight = 0
    for aid in set(src.index) | set(sil.index):
        s = src.loc[aid] if aid in src.index else None
        t = sil.loc[aid] if aid in sil.index else None
        s_upd = None if s is None else store.to_utc(s["updated_at"])
        t_upd = None if t is None else store.to_utc(t["updated_at"])
        same_version = s_upd is not None and s_upd == t_upd
        # Cung phien ban (updated_at bang nhau) -> so ngay; khac phien ban va moi hon cutoff -> dang bay
        if not same_version and ((s_upd is not None and s_upd > cutoff) or
                                 (t_upd is not None and t_upd > cutoff)):
            in_flight += 1
            continue
        t_live = t is not None and not bool(t["is_deleted"])
        sv = None if s is None else {"balance": str(s["balance"]), "status": s["status"]}
        tv = None if t is None else {"balance": str(t["balance"]), "status": t["status"]}
        if s is not None and not t_live:
            diffs.append(_diff("accounts", aid, "MISSING_IN_SILVER", sv, tv))
        elif s is None and t_live:
            diffs.append(_diff("accounts", aid, "EXTRA_IN_SILVER", None, tv))
        elif s is not None and (Decimal(s["balance"]) != Decimal(t["balance"]) or s["status"] != t["status"]):
            diffs.append(_diff("accounts", aid, "VALUE_MISMATCH", sv, tv))
    return in_flight


def reconcile(p: dict) -> dict:
    run_id = uuid.uuid4().hex[:12]
    cutoff = pd.Timestamp(p["cutoff"])
    dates = [date.fromisoformat(d) for d in p["dates"]]
    diffs = []
    in_flight = 0
    totals = {"src_count": 0, "sil_count": 0, "src_amount": ZERO, "sil_amount": ZERO}
    balanced = True

    with source.connect() as conn:
        if dates:
            totals, f1 = _reconcile_transfers(conn, dates, cutoff, diffs)
            balanced = _reconcile_ledger(conn, dates, cutoff, diffs)
            in_flight += f1
        in_flight += _reconcile_accounts(conn, cutoff, diffs)

    q = store.read(C_QUAR, columns=["detected_at"])
    if p.get("prev_run_at") and not q.empty:
        q = q[q["detected_at"].map(store.to_utc) > pd.Timestamp(p["prev_run_at"])]
    quarantine_new = int(len(q))

    status = "PASS" if not diffs else "FAIL"
    msg = ("[FULL] " if p.get("full") else "") + f"{len(diffs)} sai lech; {in_flight} ban ghi dang bay; {quarantine_new} ban ghi bi cach ly"
    run_at = now()
    store.append(C_RUNS, pd.DataFrame([{
        "run_id": run_id, "run_at": run_at, "cutoff": cutoff,
        "prev_cutoff": pd.Timestamp(p["prev_cutoff"]) if p.get("prev_cutoff") else None,
        "scope_dates": json.dumps(p["dates"]), "status": status,
        "transfer_src_count": totals["src_count"], "transfer_silver_count": totals["sil_count"],
        "transfer_src_amount": totals["src_amount"], "transfer_silver_amount": totals["sil_amount"],
        "diff_count": len(diffs), "in_flight_count": in_flight, "ledger_balanced": balanced,
        "quarantine_new": quarantine_new, "late_new": int(p.get("late_new", 0)), "message": msg,
        "is_full": bool(p.get("full", False)),
    }]), RUNS_SCHEMA)
    if diffs:
        df = pd.DataFrame(diffs)
        df.insert(0, "run_id", run_id)
        df["detected_at"] = run_at
        store.append(C_DIFFS, df, DIFF_SCHEMA)

    return {"run_id": run_id, "status": status, "diff_count": len(diffs), "in_flight": in_flight,
            "src_count": totals["src_count"], "silver_count": totals["sil_count"],
            "src_amount": str(totals["src_amount"]), "silver_amount": str(totals["sil_amount"]),
            "ledger_balanced": balanced, "message": msg,
            "sample_diffs": [{k: d[k] for k in ("source_table", "record_key", "diff_type", "dq_reason")}
                             for d in diffs[:10]]}


# ======================================================================== circuit breaker
def apply_breaker(result: dict) -> str:
    state = breaker_state()
    if result["status"] == "FAIL":
        if state != "OPEN":
            set_breaker("OPEN", result["message"], result["run_id"])
        return "OPEN"
    if state == "HALF_OPEN":
        set_breaker("CLOSED", "Doi soat lai dat sau khi duoc phe duyet HALF_OPEN", result["run_id"])
        return "CLOSED"
    return state  # PASS + CLOSED -> CLOSED ; PASS + OPEN -> van OPEN (cho nguoi phe duyet)


# ======================================================================== Gold + cong bo
def build_gold(p: dict) -> dict:
    cutoff = pd.Timestamp(p["cutoff"])
    dates = [date.fromisoformat(d) for d in p["dates"]]
    built = now()
    store.ensure_table(G_TRANSFER, GOLD_TRANSFER_SCHEMA, ["created_date"])
    store.ensure_table(G_LEDGER, GOLD_LEDGER_SCHEMA, ["created_date"])
    if not dates:
        return {"transfer_daily_version": store.version(G_TRANSFER),
                "ledger_daily_version": store.version(G_LEDGER)}

    tx = store.read(T_TRANSFER, filters=[("created_date", "in", dates)])
    acc = store.read(T_ACCOUNT, columns=["account_id", "branch_id"])
    rows = []
    if not tx.empty:
        tx["updated_at"] = pd.to_datetime(tx["updated_at"], utc=True)
        tx = tx[(~tx["is_deleted"].astype(bool)) & (tx["updated_at"] <= cutoff)]
        tx = tx.merge(acc.rename(columns={"account_id": "from_account"}), on="from_account", how="left")
        tx["branch_id"] = tx["branch_id"].fillna("UNKNOWN")
        for (d, br, st), g in tx.groupby(["created_date", "branch_id", "status"]):
            rows.append({"created_date": d, "branch_id": br, "status": st, "txn_count": len(g),
                         "total_amount": dsum(g["amount"]), "as_of_cutoff": cutoff, "built_at": built})
    store.overwrite_partitions(G_TRANSFER, pd.DataFrame(rows, columns=GOLD_TRANSFER_SCHEMA.names),
                               GOLD_TRANSFER_SCHEMA, "created_date", p["dates"])

    le = store.read(T_LEDGER, filters=[("created_date", "in", dates)])
    lrows = []
    if not le.empty:
        le["created_at"] = pd.to_datetime(le["created_at"], utc=True)
        le = le[(~le["is_deleted"].astype(bool)) & (le["created_at"] <= cutoff)]
        for d, g in le.groupby("created_date"):
            debit = dsum(g.loc[g["entry_type"] == "D", "amount"])
            credit = dsum(g.loc[g["entry_type"] == "C", "amount"])
            lrows.append({"created_date": d, "entry_count": len(g), "total_debit": debit,
                          "total_credit": credit, "imbalance": debit - credit,
                          "as_of_cutoff": cutoff, "built_at": built})
    store.overwrite_partitions(G_LEDGER, pd.DataFrame(lrows, columns=GOLD_LEDGER_SCHEMA.names),
                               GOLD_LEDGER_SCHEMA, "created_date", p["dates"])

    return {"transfer_daily_version": store.version(G_TRANSFER),
            "ledger_daily_version": store.version(G_LEDGER)}


def publish(p: dict, run_id: str, versions: dict):
    store.append(C_PUBLISH, pd.DataFrame([{
        "published_at": now(), "run_id": run_id, "cutoff": pd.Timestamp(p["cutoff"]),
        "scope_dates": json.dumps(p["dates"]),
        "transfer_daily_version": versions["transfer_daily_version"],
        "ledger_daily_version": versions["ledger_daily_version"], "status": "VERIFIED"}]),
        PUBLISH_SCHEMA)


# ======================================================================== bao tri Delta (bang do Airflow ghi)
C_MAINT = store.path("_control", "airflow_maintenance.json")


def maintain_tables(every_hours: int = 1, retain_hours: int = 168) -> str:
    """Gop file nho + don file cu cho Gold va cac bang _control do Airflow ghi.
    Silver/Bronze do Spark tu bao tri. Giu lich su 7 ngay de doc lai Gold da cong bo."""
    import os, time
    from deltalake import DeltaTable
    last = 0.0
    if os.path.exists(C_MAINT):
        last = json.load(open(C_MAINT)).get("last", 0.0)
    if time.time() - last < every_hours * 3600:
        return "skip"
    done = []
    for p in (G_TRANSFER, G_LEDGER, C_RUNS, C_DIFFS, C_BREAKER, C_PUBLISH):
        if not store.exists(p):
            continue
        dt = DeltaTable(p)
        dt.optimize.compact()
        dt.vacuum(retention_hours=retain_hours, dry_run=False, enforce_retention_duration=False)
        dt.create_checkpoint()
        done.append(p.rsplit("/", 1)[-1])
    json.dump({"last": time.time(), "tables": done}, open(C_MAINT, "w"))
    return f"maintained {done}"
