# folder: silver
# %%
%%configure
{
    "driverMemory": "28g",
    "driverCores": 4,
    "executorMemory": "28g",
    "executorCores": 4,
    "numExecutors": 2,
    "conf": {
        "spark.sql.shuffle.partitions": "8",
        "spark.microsoft.delta.optimizeWrite.enabled": "true",
        "spark.sql.session.timeZone": "UTC"
    }
}

# %% tags=["parameters"]
run_id = "manual"
env = "dev"
storage_account = "adlsdev01"
load_date = "2026-08-01"

# %%
# -------------------------------------------------------------------------
# nb_silver_merge_inventory
# Bronze -> Silver inventory: type, validate, MERGE on (store_id, product_id, inventory_date).
# Idempotency: MERGE on natural key.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F, Window as W
from delta.tables import DeltaTable
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_silver_merge_inventory")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_silver.sl_inventory"
QUARANTINE_PATH = f"{LAKE}/_quarantine/sl_inventory"

LOAD_DATE = dt.date.fromisoformat(load_date)

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Read bronze for the load date
# -------------------------------------------------------------------------
bronze = (spark.read.format("delta").load(f"{LAKE}/bronze/erp/br_inventory")
                .where(F.col("ingest_date") == F.lit(LOAD_DATE)))

rows_read = bronze.count()

# Deduplicate by natural key, keep latest
dedup_w = W.partitionBy("store_id", "product_id", "inventory_date").orderBy(F.col("_ingest_ts").desc())
clean = (bronze
    .withColumn("rn", F.row_number().over(dedup_w)).where("rn = 1").drop("rn")
    .withColumn("store_id",       F.col("store_id").cast("bigint"))
    .withColumn("product_id",     F.col("product_id").cast("bigint"))
    .withColumn("inventory_date", F.to_date("inventory_date"))
    .withColumn("on_hand_qty",    F.col("on_hand_qty").cast("int"))
)

# Validate
valid_expr = (
    "store_id IS NOT NULL AND product_id IS NOT NULL AND inventory_date IS NOT NULL "
    "AND on_hand_qty >= 0"
)
valid   = clean.where(valid_expr)
invalid = clean.join(valid.select("store_id", "product_id", "inventory_date"),
                     ["store_id", "product_id", "inventory_date"], "left_anti")

rows_quarantined = invalid.count()

if rows_quarantined > 0:
    (invalid
        .withColumn("_quarantine_reason", F.lit("null_key_or_negative_qty"))
        .withColumn("_run_id", F.lit(RUN_ID))
        .write.format("delta").mode("append").save(QUARANTINE_PATH))

# MERGE into silver
(DeltaTable.forName(spark, TARGET_TABLE).alias("t")
    .merge(valid.alias("s"),
           "t.store_id = s.store_id AND t.product_id = s.product_id AND t.inventory_date = s.inventory_date")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

rows_written = valid.count()

# DQ
target = spark.table(TARGET_TABLE)
total = target.count()
pk_not_null = target.where("store_id IS NOT NULL AND product_id IS NOT NULL AND inventory_date IS NOT NULL").count() == total
pk_unique = (target.select("store_id", "product_id", "inventory_date").distinct().count() == total)
qty_ok = target.where("on_hand_qty >= 0").count() == total

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",       "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",         "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "qty_non_negative",  "fail", 0 if qty_ok else 1,      qty_ok,      dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

failures = [r for r in dq_rows if r[3] == "fail" and not r[5]]
if failures:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}: {failures}")

# -------------------------------------------------------------------------
# Watermark (advanced only after successful write + DQ)
# -------------------------------------------------------------------------
watermark_src = spark.createDataFrame(
    [("pl_daily_sales_load", "sl_inventory", dt.datetime.utcnow(), str(LOAD_DATE), dt.datetime.utcnow(), RUN_ID)],
    "pipeline_name STRING, entity_name STRING, watermark_ts TIMESTAMP, watermark_val STRING, updated_at TIMESTAMP, updated_by_run STRING")
(DeltaTable.forName(spark, "control.ctl_watermark").alias("t")
    .merge(watermark_src.alias("s"),
           "t.pipeline_name = s.pipeline_name AND t.entity_name = s.entity_name")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

# Audit + exit
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      TARGET_TABLE, LOAD_DATE, rows_read, rows_written, rows_quarantined, "SUCCEEDED", "", started_at, ended_at,
      (ended_at - started_at).total_seconds())],
    "run_id STRING, pipeline_job_id STRING, activity_run_id STRING, notebook_name STRING, pool_name STRING, "
    "target_table STRING, load_date DATE, rows_read BIGINT, rows_written BIGINT, rows_quarantined BIGINT, "
    "status STRING, error_message STRING, started_at TIMESTAMP, ended_at TIMESTAMP, duration_sec DOUBLE")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/run_audit"))

mssparkutils.notebook.exit(json.dumps({
    "status": "SUCCEEDED",
    "run_id": RUN_ID,
    "notebook": NOTEBOOK,
    "target_table": TARGET_TABLE,
    "rows_read": rows_read,
    "rows_written": rows_written,
    "rows_quarantined": rows_quarantined
}))
