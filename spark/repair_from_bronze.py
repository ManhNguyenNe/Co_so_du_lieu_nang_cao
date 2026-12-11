"""
Buoc 2 khoi phuc: dung lai Silver tu Bronze cho dung cac khoa trong repair_request.json.

Bronze giu nguyen moi su kien CDC -> doc lai su kien cua cac khoa bi lech, lay ban moi nhat
theo LSN va MERGE vao Silver bang CUNG logic voi job streaming (cdc_common).
Khong cham vao du lieu nguon.
"""
import json, os, sys, time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import cdc_common as cc

ROOT = os.environ.get("DELTA_ROOT", "/data/delta")
REQ = f"{ROOT}/_control/repair_request.json"

if not os.path.exists(REQ):
    sys.exit(f"Khong tim thay {REQ}. Chay request_repair.py trong container airflow truoc.")
req = json.load(open(REQ))

spark = (
    SparkSession.builder.appName("repair-silver-from-bronze")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

result = {"run_id": req["run_id"], "repaired": {}}
for src_table, cfg in cc.SILVER.items():
    keys = req["keys"].get(src_table, [])
    dates = req.get("ledger_dates", []) if src_table == "ledger_entries" else []
    if not keys and not dates:
        continue
    bronze = spark.read.format("delta").load(f"{ROOT}/bronze/{src_table}")
    k = cfg["key"][0]
    events = bronze.select("msg_key", "msg_value", "kafka_offset")
    parsed = cc.parse_events(events, src_table)
    cond = F.lit(False)
    if keys:
        cond = cond | F.col(k).cast("string").isin(keys)
    if dates:
        cond = cond | F.col("created_date").cast("string").isin(dates)
    good = parsed.filter(cond & F.col("dq_reason").isNull())
    latest = cc.latest_per_key(good, src_table).persist()
    n = latest.count()
    if n == 0:
        result["repaired"][src_table] = 0
        print(f"[{src_table}] Bronze khong co su kien cho cac khoa yeu cau", flush=True)
        continue
    for attempt in range(1, 6):  # job streaming co the ghi cung luc -> thu lai khi xung dot
        try:
            cc.merge_into_silver(spark, latest, f"{ROOT}/silver/{cfg['table']}", src_table,
                                 allow_equal_lsn=True)
            break
        except Exception as ex:
            if attempt == 5:
                raise
            print(f"[{src_table}] xung dot ghi, thu lai lan {attempt + 1}: {type(ex).__name__}", flush=True)
            time.sleep(5 * attempt)
    result["repaired"][src_table] = n
    print(f"[{src_table}] Da dung lai {n} ban ghi tu Bronze", flush=True)

result["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
done = f"{ROOT}/_control/repair_done_{req['run_id']}.json"
json.dump(result, open(done, "w"), indent=2)
os.chmod(done, 0o666)
os.remove(REQ)
print(f"Hoan tat: {result}", flush=True)
