# folder: silver
# %%
%%configure
{
    "driverMemory": "28g",
    "driverCores": 4,
    "executorMemory": "28g",
    "executorCores": 4,
    "numExecutors": 4,
    "conf": {
        "spark.sql.shuffle.partitions": "32",
        "spark.microsoft.delta.optimizeWrite.enabled": "true",
        "spark.sql.session.timeZone": "UTC"
    }
}

# %% tags=["parameters"]
run_id = "manual"
env = "dev"
storage_account = "adlsdev01"
start_date = "2026-08-01"
end_date = "2026-08-01"

# %%
# -------------------------------------------------------------------------
# nb_silver_merge_orders
# Bronze -> Silver: type, dedupe, conform, quarantine, MERGE on order_id.
# Idempotency: MERGE on business key (order_id).
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F, Window as W
from delta.tables import DeltaTable
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_silver_merge_orders")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_silver.sl_orders"
QUARANTINE_PATH = f"{LAKE}/_quarantine/sl_orders"

START = dt.date.fromisoformat(start_date)
END   = dt.date.fromisoformat(end_date)

ALLOWED_STATUS = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Read bronze for the date window
# -------------------------------------------------------------------------
bronze = (spark.read.format("delta").load(f"{LAKE}/bronze/erp/br_orders")
                .where((F.col("ingest_date") >= F.lit(str(START))) &
                       (F.col("ingest_date") <= F.lit(str(END)))))

rows_read = bronze.count()

# -------------------------------------------------------------------------
# Deduplicate by order_id, keep latest ingest_ts
# -------------------------------------------------------------------------
dedup_w = W.partitionBy("order_id").orderBy(F.col("_ingest_ts").desc())
clean = (bronze
    .withColumn("rn", F.row_number().over(dedup_w)).where("rn = 1").drop("rn")
    .withColumn("order_id",     F.col("order_id").cast("bigint"))
    .withColumn("customer_id",  F.col("customer_id").cast("bigint"))
    .withColumn("product_id",   F.col("product_id").cast("bigint"))
    .withColumn("store_id",     F.col("store_id").cast("bigint"))
    .withColumn("order_ts",     F.to_timestamp("order_ts"))
    .withColumn("order_date",   F.to_date("order_ts"))
    .withColumn("quantity",     F.col("quantity").cast("int"))
    .withColumn("unit_price",   F.col("unit_price").cast("decimal(18,2)"))
    .withColumn("discount_pct", F.col("discount_pct").cast("double"))
    .withColumn("order_amount", F.col("order_amount").cast("decimal(18,2)"))
    .withColumn("status",       F.upper(F.trim(F.col("status"))))
)

# -------------------------------------------------------------------------
# Conform: coalesce unit_price from dim_product, discount_pct to 0,
# recompute order_amount when the raw value is missing or negative.
# -------------------------------------------------------------------------
product = (spark.table("sales_gold.dim_product")
                .where(F.col("is_active") == True)
                .select("product_id", "unit_price")
                .withColumnRenamed("unit_price", "product_unit_price"))

clean = (clean
    .join(product, "product_id", "left")
    .withColumn("unit_price",   F.coalesce(F.col("unit_price"), F.col("product_unit_price"), F.lit(0.00)))
    .withColumn("discount_pct", F.coalesce(F.col("discount_pct"), F.lit(0.0)))
    .withColumn("order_amount",
                F.when(F.col("order_amount").isNull() | (F.col("order_amount") < 0),
                       F.round(F.col("quantity") * F.col("unit_price") * (F.lit(1.0) - F.col("discount_pct")), 2))
                 .otherwise(F.col("order_amount")))
    .drop("product_unit_price")
)

# -------------------------------------------------------------------------
# Validate and split valid / quarantine
# -------------------------------------------------------------------------
valid_expr = (
    "order_id IS NOT NULL AND customer_id IS NOT NULL AND product_id IS NOT NULL AND store_id IS NOT NULL "
    "AND order_ts IS NOT NULL AND quantity > 0 AND unit_price >= 0 AND order_amount >= 0 "
    "AND status IN ('PLACED','SHIPPED','DELIVERED','CANCELLED','RETURNED')"
)

valid   = clean.where(valid_expr)
invalid = clean.join(valid.select("order_id"), "order_id", "left_anti")

rows_quarantined = invalid.count()

if rows_quarantined > 0:
    (invalid
        .withColumn("_quarantine_reason", F.lit("null_key_or_bad_numeric_or_invalid_status"))
        .withColumn("_run_id", F.lit(RUN_ID))
        .write.format("delta").mode("append").save(QUARANTINE_PATH))

# -------------------------------------------------------------------------
# MERGE valid into silver
# -------------------------------------------------------------------------
(DeltaTable.forName(spark, TARGET_TABLE).alias("t")
    .merge(valid.alias("s"), "t.order_id = s.order_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

rows_written = valid.count()

# -------------------------------------------------------------------------
# DQ gate
# -------------------------------------------------------------------------
target = spark.table(TARGET_TABLE)
total = target.count()
distinct = target.select("order_id").distinct().count()
pk_unique = total == distinct
pk_not_null = target.where("order_id IS NOT NULL").count() == total
fk_customer = target.join(spark.table("sales_gold.dim_customer").where("_is_current = true").select("customer_id"),
                          "customer_id", "left_anti").count()
fk_product  = target.join(spark.table("sales_gold.dim_product").select("product_id"),
                          "product_id", "left_anti").count()
fk_store    = target.join(spark.table("sales_gold.dim_store").select("store_id"),
                          "store_id", "left_anti").count()
amount_ok = target.where("order_amount >= 0").count() == total

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",       "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",         "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "amount_non_negative", "fail", 0 if amount_ok else 1,  amount_ok,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "fk_customer",       "warn", fk_customer, fk_customer == 0, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "fk_product",        "warn", fk_product,  fk_product == 0,  dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "fk_store",          "warn", fk_store,    fk_store == 0,    dt.datetime.utcnow())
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
    [("pl_daily_sales_load", "sl_orders", dt.datetime.utcnow(), str(END), dt.datetime.utcnow(), RUN_ID)],
    "pipeline_name STRING, entity_name STRING, watermark_ts TIMESTAMP, watermark_val STRING, updated_at TIMESTAMP, updated_by_run STRING")
(DeltaTable.forName(spark, "control.ctl_watermark").alias("t")
    .merge(watermark_src.alias("s"),
           "t.pipeline_name = s.pipeline_name AND t.entity_name = s.entity_name")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

# -------------------------------------------------------------------------
# Audit + exit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      TARGET_TABLE, START, rows_read, rows_written, rows_quarantined, "SUCCEEDED", "", started_at, ended_at,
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
