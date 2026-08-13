# folder: gold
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
# nb_gold_build_fact_inventory
# Silver inventory + dimensions -> fact_inventory.
# Idempotency: replaceWhere on date_key.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_gold_build_fact_inventory")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_gold.fact_inventory"

LOAD_DATE = dt.date.fromisoformat(load_date)
DATE_KEY = int(LOAD_DATE.strftime("%Y%m%d"))

started_at = dt.datetime.utcnow()

product = spark.table("sales_gold.dim_product").select("product_id", "product_sk")
store   = spark.table("sales_gold.dim_store").select("store_id", "store_sk")

silver = (spark.read.format("delta").load(f"{LAKE}/silver/sales/sl_inventory")
                .where(F.col("inventory_date") == F.lit(LOAD_DATE)))

rows_read = silver.count()

gold = (silver.alias("i")
    .join(product.alias("p"), "product_id", "left")
    .join(store.alias("s"),   "store_id",   "left")
    .select(
        F.lit(DATE_KEY).alias("date_key"),
        F.coalesce(F.col("p.product_sk"), F.lit(-1)).alias("product_sk"),
        F.coalesce(F.col("s.store_sk"),   F.lit(-1)).alias("store_sk"),
        F.col("i.on_hand_qty"),
        F.current_timestamp().alias("_ingest_ts"),
        F.lit(RUN_ID).alias("_run_id")
    )
)

(gold.write.format("delta").mode("overwrite")
   .option("replaceWhere", f"date_key = {DATE_KEY}")
   .saveAsTable(TARGET_TABLE))

rows_written = gold.count()

# DQ
target = spark.table(TARGET_TABLE)
total = target.count()
pk_not_null = target.where("product_sk IS NOT NULL AND store_sk IS NOT NULL AND date_key IS NOT NULL").count() == total
pk_unique = target.select("date_key", "product_sk", "store_sk").distinct().count() == total
qty_ok = target.where("on_hand_qty >= 0").count() == total

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",      "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",        "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "qty_non_negative", "fail", 0 if qty_ok else 1,      qty_ok,      dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

failures = [r for r in dq_rows if r[3] == "fail" and not r[5]]
if failures:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}: {failures}")

# Audit + exit
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      TARGET_TABLE, LOAD_DATE, rows_read, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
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
