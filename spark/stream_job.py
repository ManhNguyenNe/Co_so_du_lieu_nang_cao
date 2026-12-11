"""
CDC Streaming job: Kafka (Debezium) -> Delta Lake Bronze -> Silver.

- Bronze : nguyen ban tin CDC, append-only, idempotent theo batch_id.
- Silver : trang thai moi nhat, MERGE theo khoa chinh, chi ghi de khi LSN moi hon.
- Tang 1-2: ban ghi loi -> _control/quarantine (khong vao Silver).
- Watermark: max(thoi diem commit nguon) - WATERMARK_DELAY_MINUTES (_control/watermark);
  giu trong bo nho, chi ghi xuong khi tien them >= WATERMARK_WRITE_STEP_SECONDS.
- Du lieu den tre: van vao Silver + ghi _control/late_records.
- Bao tri: moi MAINTENANCE_EVERY_MINUTES chay OPTIMIZE + VACUUM tren cac bang do Spark quan ly
  (chay tuan tu trong foreachBatch -> khong xung dot voi MERGE).
"""
import os
import time
from datetime import datetime, timedelta, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import cdc_common as cc

ROOT = os.environ.get("DELTA_ROOT", "/data/delta")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
DELAY_MIN = int(os.environ.get("WATERMARK_DELAY_MINUTES", "10"))
WM_STEP_S = int(os.environ.get("WATERMARK_WRITE_STEP_SECONDS", "30"))
TRIGGER = os.environ.get("STREAM_TRIGGER", "30 seconds")
MAINT_EVERY_MIN = int(os.environ.get("MAINTENANCE_EVERY_MINUTES", "60"))
RETAIN_HOURS = int(os.environ.get("VACUUM_RETAIN_HOURS", "24"))
TOPIC_PREFIX = "bank.public."
TOPIC_PATTERN = r"bank\.public\..*|__debezium-heartbeat\.bank"

P = {
    "bronze": f"{ROOT}/bronze",
    "silver": f"{ROOT}/silver",
    "control": f"{ROOT}/_control",
    "checkpoint": f"{ROOT}/_checkpoints/cdc_stream",
}
WM_PATH = f"{P['control']}/watermark"

# Thu muc gold/_control mo quyen ghi cho Airflow (uid 50000)
for d in (ROOT, f"{ROOT}/gold", P["control"]):
    os.makedirs(d, exist_ok=True)
    os.chmod(d, 0o777)

spark = (
    SparkSession.builder.appName("cdc-bronze-silver")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

STATE = {"wm_max": None, "wm_written": None, "last_maint": 0.0}  # 0 -> bao tri ngay batch dau sau khi khoi dong


def append_idempotent(df: DataFrame, path: str, app_id: str, batch_id: int, partition=None):
    w = (df.write.format("delta").mode("append")
         .option("txnAppId", app_id).option("txnVersion", batch_id))
    if partition:
        w = w.partitionBy(partition)
    w.save(path)


def load_watermark():
    if DeltaTable.isDeltaTable(spark, WM_PATH):
        rows = spark.read.format("delta").load(WM_PATH).collect()
        if rows:
            STATE["wm_max"] = STATE["wm_written"] = rows[0]["max_commit_ts"]


def write_watermark(max_ts: datetime, batch_id: int):
    (spark.createDataFrame([(max_ts, batch_id)], "max_commit_ts timestamp, batch_id long")
     .select(F.lit("bank_source").alias("source"), "max_commit_ts",
             (F.col("max_commit_ts") - F.expr(f"INTERVAL {DELAY_MIN} MINUTES")).alias("watermark"),
             F.lit(DELAY_MIN).alias("delay_minutes"), "batch_id",
             F.current_timestamp().alias("updated_at"))
     .write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(WM_PATH))
    STATE["wm_written"] = max_ts


def current_watermark():
    m = STATE["wm_max"]
    return None if m is None else m - timedelta(minutes=DELAY_MIN)


def run_maintenance():
    t0 = time.time()
    paths = [f"{P['bronze']}/{t}" for t in cc.SILVER] + \
            [f"{P['silver']}/{c['table']}" for c in cc.SILVER.values()] + \
            [WM_PATH, f"{P['control']}/quarantine", f"{P['control']}/late_records"]
    for p in paths:
        try:
            cc.maintain(spark, p, RETAIN_HOURS)
        except Exception as ex:  # bao tri loi khong duoc lam dung stream
            print(f"[maintenance] {p}: {ex}", flush=True)
    STATE["last_maint"] = time.time()
    print(f"[maintenance] OPTIMIZE+VACUUM {len(paths)} bang trong {time.time() - t0:.1f}s", flush=True)


def process_batch(df: DataFrame, batch_id: int):
    raw = df.select(
        F.col("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("msg_key"),
        F.col("value").cast("string").alias("msg_value"),
    ).withColumn("ingested_at", F.current_timestamp()) \
     .withColumn("ingest_date", F.to_date("ingested_at")) \
     .withColumn("batch_id", F.lit(batch_id)) \
     .withColumn("commit_ms", F.coalesce(
         F.get_json_object("msg_value", "$.source.ts_ms"),
         F.get_json_object("msg_value", "$.ts_ms")).cast("long")).persist()

    # Mot action duy nhat: so su kien theo topic + thoi diem commit lon nhat
    summary = raw.groupBy("topic").agg(F.count("*").alias("n"), F.max("commit_ms").alias("mx")).collect()
    if not summary:
        raw.unpersist()
        return
    counts = {r["topic"]: r["n"] for r in summary}
    batch_max = max((r["mx"] for r in summary if r["mx"] is not None), default=None)
    prev_wm = current_watermark()
    stats = {}

    for src_table, cfg in cc.SILVER.items():
        n = counts.get(TOPIC_PREFIX + src_table, 0)
        if n == 0:
            continue
        t = raw.filter(F.col("topic") == TOPIC_PREFIX + src_table)

        # ---------------- BRONZE
        bronze = t.select(
            "kafka_partition", "kafka_offset", "kafka_ts", "msg_key", "msg_value",
            F.get_json_object("msg_value", "$.op").alias("op"),
            F.get_json_object("msg_value", "$.source.lsn").cast("long").alias("source_lsn"),
            F.col("commit_ms").alias("source_ts_ms"),
            "ingested_at", "ingest_date", "batch_id")
        append_idempotent(bronze, f"{P['bronze']}/{src_table}", f"bronze_{src_table}", batch_id, "ingest_date")

        # ---------------- PARSE + TANG 1-2
        parsed = cc.parse_events(t, src_table).persist()
        flags = parsed.agg(
            F.sum(F.col("dq_reason").isNotNull().cast("int")).alias("bad"),
            F.sum(((F.col("dq_reason").isNull()) &
                   (F.lit(prev_wm).cast("timestamp").isNotNull()) &
                   (F.col("last_commit_ts") < F.lit(prev_wm).cast("timestamp"))).cast("int")).alias("late"),
        ).collect()[0]
        n_bad, n_late = int(flags["bad"] or 0), int(flags["late"] or 0)

        if n_bad:
            q = parsed.filter(F.col("dq_reason").isNotNull()).select(
                F.lit(src_table).alias("source_table"), cc.key_json(cfg).alias("record_key"),
                "dq_reason", F.lit("HIGH").alias("severity"), "last_lsn", "last_commit_ts",
                F.col("msg_value").alias("raw_value"), F.current_timestamp().alias("detected_at"),
                F.lit(batch_id).alias("batch_id"))
            append_idempotent(q, f"{P['control']}/quarantine", f"quarantine_{src_table}", batch_id)

        good = parsed.filter(F.col("dq_reason").isNull())
        if n_late:
            lr = good.filter(F.col("last_commit_ts") < F.lit(prev_wm).cast("timestamp")).select(
                F.lit(src_table).alias("source_table"), cc.key_json(cfg).alias("record_key"),
                F.to_date("last_commit_ts").alias("commit_date"), "last_commit_ts",
                F.lit(prev_wm).cast("timestamp").alias("watermark_at_arrival"),
                F.current_timestamp().alias("ingested_at"), F.lit(batch_id).alias("batch_id"))
            append_idempotent(lr, f"{P['control']}/late_records", f"late_{src_table}", batch_id)

        # ---------------- SILVER
        cc.merge_into_silver(spark, cc.latest_per_key(good, src_table),
                             f"{P['silver']}/{cfg['table']}", src_table)
        parsed.unpersist()
        stats[src_table] = {"events": n, "quarantined": n_bad, "late": n_late}

    # ---------------- WATERMARK (ke ca heartbeat), ghi co dieu tiet
    if batch_max is not None:
        batch_ts = datetime.fromtimestamp(batch_max / 1000, tz=timezone.utc).replace(tzinfo=None)
        if STATE["wm_max"] is None or batch_ts > STATE["wm_max"]:
            STATE["wm_max"] = batch_ts
        w = STATE["wm_written"]
        if w is None or (STATE["wm_max"] - w).total_seconds() >= WM_STEP_S:
            write_watermark(STATE["wm_max"], batch_id)
            stats["watermark_written"] = str(STATE["wm_max"])

    raw.unpersist()
    if stats:
        print(f"[batch {batch_id}] {stats}", flush=True)

    # ---------------- BAO TRI DINH KY
    if time.time() - STATE["last_maint"] >= MAINT_EVERY_MIN * 60:
        run_maintenance()


load_watermark()
source = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribePattern", TOPIC_PATTERN)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 200000)
    .load()
)
query = (
    source.writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", P["checkpoint"])
    .trigger(processingTime=TRIGGER)
    .start()
)
print(f"Streaming started: trigger={TRIGGER} watermark_delay={DELAY_MIN}m maintenance={MAINT_EVERY_MIN}m",
      flush=True)
query.awaitTermination()
