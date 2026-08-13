# folder: gold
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
# nb_gold_build_fact_orders
# Silver orders + dimensions -> fact_orders.
# Idempotency: replaceWhere on the processed date_key range.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_gold_build_fact_orders")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_gold.fact_orders"

START = dt.date.fromisoformat(start_date)
END   = dt.date.fromisoformat(end_date)
START_KEY = int(START.strftime("%Y%m%d"))
END_KEY   = int(END.strftime("%Y%m%d"))

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Dimensions
# -------------------------------------------------------------------------
customer = (spark.table("sales_gold.dim_customer")
                 .where("_is_current = true")
                 .select("customer_id", "customer_sk"))
product  = (spark.table("sales_gold.dim_product")
                 .select("product_id", "product_sk"))
store    = (spark.table("sales_gold.dim_store")
                 .select("store_id", "store_sk"))

# -------------------------------------------------------------------------
# Read silver for the date window and join to dimensions
# -------------------------------------------------------------------------
silver = (spark.read.format("delta").load(f"{LAKE}/silver/sales/sl_orders")
                .where((F.col("order_date") >= F.lit(START)) &
                       (F.col("order_date") <= F.lit(END))))

rows_read = silver.count()

gold = (silver.alias("o")
    .join(customer.alias("c"), "customer_id", "left")
    .join(product.alias("p"),  "product_id",  "left")
    .join(store.alias("s"),    "store_id",    "left")
    .select(
        F.col("o.order_id"),
        F.coalesce(F.col("c.customer_sk"), F.lit(-1)).alias("customer_sk"),
        F.coalesce(F.col("p.product_sk"),  F.lit(-1)).alias("product_sk"),
        F.coalesce(F.col("s.store_sk"),    F.lit(-1)).alias("store_sk"),
        F.date_format("o.order_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("o.order_ts"),
        F.col("o.quantity"),
        F.col("o.unit_price"),
        F.col("o.discount_pct"),
        F.col("o.order_amount"),
        F.col("o.status"),
        F.current_timestamp().alias("_ingest_ts"),
        F.lit(RUN_ID).alias("_run_id")
    )
)

# -------------------------------------------------------------------------
# Write with replaceWhere for idempotency.
# -------------------------------------------------------------------------
if START == END:
    replace_clause = f"date_key = {START_KEY}"
else:
    replace_clause = f"date_key >= {START_KEY} AND date_key <= {END_KEY}"

(gold.write.format("delta").mode("overwrite")
   .option("replaceWhere", replace_clause)
   .saveAsTable(TARGET_TABLE))

rows_written = gold.count()

# -------------------------------------------------------------------------
# DQ gate
# -------------------------------------------------------------------------
target = spark.table(TARGET_TABLE)
total = target.count()
distinct = target.select("order_id").distinct().count()
pk_unique = total == distinct
pk_not_null = target.where("order_id IS NOT NULL").count() == total
amount_ok = target.where("order_amount >= 0").count() == total
unknown_customers = target.where("customer_sk = -1").count()
unknown_products  = target.where("product_sk = -1").count()
unknown_stores    = target.where("store_sk = -1").count()

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",       "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",         "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "amount_non_negative", "fail", 0 if amount_ok else 1,  amount_ok,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "unknown_customer",  "warn", unknown_customers, unknown_customers == 0, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "unknown_product",   "warn", unknown_products,  unknown_products == 0,  dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "unknown_store",     "warn", unknown_stores,    unknown_stores == 0,    dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

failures = [r for r in dq_rows if r[3] == "fail" and not r[5]]
if failures:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}: {failures}")

# -------------------------------------------------------------------------
# Audit + exit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      TARGET_TABLE, START, rows_read, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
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
    "rows_written": rows_written
}))
