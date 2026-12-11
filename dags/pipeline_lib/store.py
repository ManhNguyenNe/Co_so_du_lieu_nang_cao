"""Doc/ghi bang Delta tu Airflow bang thu vien deltalake (delta-rs)."""
import os
from typing import Optional

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

ROOT = os.environ.get("DELTA_ROOT", "/data/delta")


def path(*parts: str) -> str:
    return "/".join([ROOT, *parts])


def exists(p: str) -> bool:
    return DeltaTable.is_deltatable(p)


def read(p: str, filters=None, columns=None) -> pd.DataFrame:
    if not exists(p):
        return pd.DataFrame(columns=columns or [])
    return DeltaTable(p).to_pandas(filters=filters, columns=columns)


def version(p: str) -> Optional[int]:
    return DeltaTable(p).version() if exists(p) else None


def append(p: str, df: pd.DataFrame, schema: pa.Schema, partition_by=None):
    tbl = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
    write_deltalake(p, tbl, mode="append", partition_by=partition_by, schema_mode="merge")


def overwrite_partitions(p: str, df: pd.DataFrame, schema: pa.Schema, part_col: str, values):
    """Ghi de dung cac phan vung part_col IN values (idempotent khi chay lai)."""
    tbl = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
    if not exists(p):
        write_deltalake(p, tbl, mode="append", partition_by=[part_col])
        return
    vals = ", ".join(f"'{v}'" for v in values)
    write_deltalake(p, tbl, mode="overwrite", predicate=f"{part_col} IN ({vals})")


def to_utc(ts) -> Optional[pd.Timestamp]:
    if ts is None or (isinstance(ts, float) and pd.isna(ts)):
        return None
    t = pd.Timestamp(ts)
    return t.tz_localize("UTC") if t.tzinfo is None else t.tz_convert("UTC")


def ensure_table(p: str, schema: pa.Schema, partition_by=None):
    """Tao bang Delta rong neu chua co (de luon co phien ban de tro toi)."""
    if not exists(p):
        write_deltalake(p, schema.empty_table(), mode="append", partition_by=partition_by)
