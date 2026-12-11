"""
Logic CDC dung chung cho job streaming (stream_job.py) va job khoi phuc (repair_from_bronze.py):
giai ma ban tin Debezium, kiem tra chat luong tang 1-2, lay ban moi nhat theo khoa, MERGE vao Silver.
"""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType

S = StringType()
DEC = "decimal(18,2)"

SOURCE_SCHEMAS = {
    "accounts": StructType([
        StructField("account_id", S), StructField("customer_name", S), StructField("branch_id", S),
        StructField("currency", S), StructField("balance", S), StructField("status", S),
        StructField("created_at", S), StructField("updated_at", S)]),
    "transactions": StructType([
        StructField("transaction_id", S), StructField("from_account", S), StructField("to_account", S),
        StructField("amount", S), StructField("currency", S), StructField("status", S),
        StructField("created_at", S), StructField("updated_at", S)]),
    "ledger_entries": StructType([
        StructField("entry_id", LongType()), StructField("transaction_id", S), StructField("account_id", S),
        StructField("entry_type", S), StructField("amount", S), StructField("created_at", S)]),
}
SOURCE_INFO = StructType([StructField("lsn", LongType()), StructField("ts_ms", LongType()),
                          StructField("snapshot", S), StructField("txId", LongType())])


def envelope(schema):
    return StructType([StructField("before", schema), StructField("after", schema),
                       StructField("source", SOURCE_INFO), StructField("op", S),
                       StructField("ts_ms", LongType())])


SILVER = {
    "accounts": {
        "table": "dim_account", "key": ["account_id"], "partition": None,
        "cols": lambda r: [
            r("account_id"), r("customer_name"), r("branch_id"), r("currency"),
            r("balance").cast(DEC).alias("balance"), r("status"),
            F.to_timestamp(r("created_at")).alias("created_at"),
            F.to_timestamp(r("updated_at")).alias("updated_at")],
        "checks": lambda: [
            ("NULL_KEY", F.col("account_id").isNull()),
            ("NEGATIVE_BALANCE", F.col("balance").isNull() | (F.col("balance") < 0)),
            ("INVALID_STATUS", ~F.col("status").isin("ACTIVE", "LOCKED", "CLOSED")),
            ("INVALID_CURRENCY", F.length("currency") != 3),
        ],
    },
    "transactions": {
        "table": "fact_transfer", "key": ["transaction_id"], "partition": "created_date",
        "cols": lambda r: [
            r("transaction_id"), r("from_account"), r("to_account"),
            r("amount").cast(DEC).alias("amount"), r("currency"), r("status"),
            F.to_timestamp(r("created_at")).alias("created_at"),
            F.to_timestamp(r("updated_at")).alias("updated_at")],
        "checks": lambda: [
            ("NULL_KEY", F.col("transaction_id").isNull()),
            ("INVALID_AMOUNT", F.col("amount").isNull() | (F.col("amount") <= 0)),
            ("SAME_ACCOUNT", F.col("from_account") == F.col("to_account")),
            ("INVALID_STATUS", ~F.col("status").isin("INIT", "PENDING", "SUCCESS", "FAILED", "REVERSED")),
            ("INVALID_CURRENCY", F.length("currency") != 3),
            ("NULL_EVENT_TIME", F.col("created_at").isNull()),
        ],
    },
    "ledger_entries": {
        "table": "fact_ledger_entry", "key": ["entry_id"], "partition": "created_date",
        "cols": lambda r: [
            r("entry_id"), r("transaction_id"), r("account_id"), r("entry_type"),
            r("amount").cast(DEC).alias("amount"),
            F.to_timestamp(r("created_at")).alias("created_at")],
        "checks": lambda: [
            ("NULL_KEY", F.col("entry_id").isNull() | F.col("transaction_id").isNull()),
            ("INVALID_ENTRY_TYPE", ~F.col("entry_type").isin("D", "C")),
            ("INVALID_AMOUNT", F.col("amount").isNull() | (F.col("amount") <= 0)),
            ("NULL_EVENT_TIME", F.col("created_at").isNull()),
        ],
    },
}


def key_json(cfg):
    return F.to_json(F.struct(*[F.col(k) for k in cfg["key"]]))


def parse_events(events: DataFrame, src_table: str) -> DataFrame:
    """events: can cot msg_value (JSON Debezium) va kafka_offset.
    Tra ve ban ghi da giai ma + is_deleted, last_lsn, last_commit_ts, dq_reason."""
    cfg = SILVER[src_table]
    ev = events.withColumn("e", F.from_json("msg_value", envelope(SOURCE_SCHEMAS[src_table])))
    ev = ev.filter(F.col("e.op").isNotNull())
    ev = ev.withColumn("r", F.when(F.col("e.op") == "d", F.col("e.before")).otherwise(F.col("e.after")))

    def r(name):
        return F.col("r").getField(name).alias(name)

    parsed = ev.select(
        *cfg["cols"](r),
        (F.col("e.op") == "d").alias("is_deleted"),
        F.coalesce(F.col("e.source.lsn"), F.lit(0)).alias("last_lsn"),
        (F.col("e.source.ts_ms") / 1000).cast("timestamp").alias("last_commit_ts"),
        F.col("kafka_offset"),
        F.col("msg_value"),
    )
    if cfg["partition"]:
        parsed = parsed.withColumn("created_date", F.to_date("created_at"))

    reason = F.lit(None).cast("string")
    for code, cond in reversed(cfg["checks"]()):
        reason = F.when(cond & ~F.col("is_deleted"), F.lit(code)).otherwise(reason)
    return parsed.withColumn("dq_reason", reason)


def latest_per_key(good: DataFrame, src_table: str) -> DataFrame:
    cfg = SILVER[src_table]
    w = Window.partitionBy(*cfg["key"]).orderBy(F.col("last_lsn").desc(), F.col("kafka_offset").desc())
    return (good.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
            .drop("_rn", "kafka_offset", "msg_value", "dq_reason")
            .withColumn("silver_updated_at", F.current_timestamp()))


def merge_into_silver(spark: SparkSession, latest: DataFrame, path: str, src_table: str,
                      allow_equal_lsn: bool = False):
    """MERGE theo khoa chinh, chi ghi de khi LSN moi hon (hoac bang, voi job khoi phuc).
    DELETE: chi danh dau xoa mem (ban tin DELETE chi co khoa chinh)."""
    cfg = SILVER[src_table]
    if not DeltaTable.isDeltaTable(spark, path):
        w0 = latest.limit(0).write.format("delta").mode("overwrite")
        if cfg["partition"]:
            w0 = w0.partitionBy(cfg["partition"])
        w0.save(path)
    newer = "s.last_lsn >= t.last_lsn" if allow_equal_lsn else "s.last_lsn > t.last_lsn"
    cond = " AND ".join(f"t.{k} = s.{k}" for k in cfg["key"])
    (DeltaTable.forPath(spark, path).alias("t")
     .merge(latest.alias("s"), cond)
     .whenMatchedUpdate(condition=f"{newer} AND s.is_deleted", set={
         "is_deleted": "true", "last_lsn": "s.last_lsn",
         "last_commit_ts": "s.last_commit_ts", "silver_updated_at": "s.silver_updated_at"})
     .whenMatchedUpdateAll(condition=f"{newer} AND NOT s.is_deleted")
     .whenNotMatchedInsertAll(condition="NOT s.is_deleted")
     .execute())


def maintain(spark: SparkSession, path: str, retain_hours: int):
    """Gop file nho (OPTIMIZE) va don file khong con dung (VACUUM)."""
    if not DeltaTable.isDeltaTable(spark, path):
        return
    dt = DeltaTable.forPath(spark, path)
    dt.optimize().executeCompaction()
    dt.vacuum(retain_hours)
