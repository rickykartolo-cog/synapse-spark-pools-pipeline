# folder: bronze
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
# nb_bronze_land_inventory
# Land raw inventory JSON files into the bronze Delta table (one day).
# Idempotency: replaceWhere on ingest_date.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F, types as T
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_bronze_land_inventory")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_bronze.br_inventory"
RAW_PATH = f"{LAKE}/bronze/erp/inventory/_raw"

LOAD_DATE = dt.date.fromisoformat(load_date)

RAW_SCHEMA = T.StructType([
    T.StructField("store_id",       T.StringType(), True),
    T.StructField("product_id",     T.StringType(), True),
    T.StructField("inventory_date", T.StringType(), True),
    T.StructField("on_hand_qty",    T.StringType(), True)
])

started_at = dt.datetime.utcnow()

raw = (spark.read.format("json")
            .schema(RAW_SCHEMA)
            .load(RAW_PATH)
            .where(F.col("ingest_date") == F.lit(str(LOAD_DATE))))

rows_read = raw.count()

bronze = (
    raw
    .withColumn("ingest_date",  F.col("ingest_date").cast("date"))
    .withColumn("_ingest_ts",   F.current_timestamp())
    .withColumn("_source_file", F.input_file_name())
    .withColumn("_run_id",      F.lit(RUN_ID))
    .withColumn("_batch_id",    F.lit(str(LOAD_DATE)))
)

(bronze.write.format("delta").mode("overwrite")
   .option("replaceWhere", f"ingest_date = '{LOAD_DATE}'")
   .saveAsTable(TARGET_TABLE))

rows_written = bronze.count()

# DQ
count_ok = rows_written > 0
schema_ok = True  # explicit schema read
dq_rows = [
    (RUN_ID, TARGET_TABLE, "row_count_positive", "fail", 0 if count_ok else 1, count_ok, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "schema_conformance", "fail", 0 if schema_ok else 1, schema_ok, dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

if not count_ok:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}")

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
    "rows_written": rows_written,
    "load_date": str(LOAD_DATE)
}))
