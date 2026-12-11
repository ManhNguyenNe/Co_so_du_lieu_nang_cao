"""Truy van DB nguon (PostgreSQL tren may chinh) bang user chi doc cdc_user."""
import os
from contextlib import contextmanager

import pandas as pd
import psycopg2


@contextmanager
def connect():
    conn = psycopg2.connect(
        host=os.environ["SOURCE_PG_HOST"], port=os.environ.get("SOURCE_PG_PORT", "5432"),
        dbname=os.environ["SOURCE_PG_DB"], user=os.environ["CDC_DB_USER"],
        password=os.environ["CDC_DB_PASSWORD"], options="-c TimeZone=UTC",
        application_name="airflow_reconcile",
    )
    try:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        yield conn
    finally:
        conn.close()


def query(conn, sql: str, params=None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params or {})
        cols = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)
