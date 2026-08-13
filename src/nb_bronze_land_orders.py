# folder: bronze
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
# nb_bronze_land_orders
# Land raw order JSON files into the bronze Delta table.
# Idempotency: replaceWhere on the processed date range.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F, types as T
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_bronze_land_orders")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_bronze.br_orders"
RAW_PATH = f"{LAKE}/bronze/erp/orders/_raw"

START = dt.date.fromisoformat(start_date)
END   = dt.date.fromisoformat(end_date)

RAW_SCHEMA = T.StructType([
    T.StructField("order_id",     T.StringType(), True),
    T.StructField("customer_id",  T.StringType(), True),
    T.StructField("product_id",   T.StringType(), True),
    T.StructField("store_id",     T.StringType(), True),
    T.StructField("order_ts",     T.StringType(), True),
    T.StructField("quantity",     T.StringType(), True),
    T.StructField("unit_price",   T.StringType(), True),
    T.StructField("discount_pct", T.StringType(), True),
    T.StructField("order_amount", T.StringType(), True),
    T.StructField("status",       T.StringType(), True)
])

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Read raw JSON (partitioned by ingest_date)
# -------------------------------------------------------------------------
raw = (spark.read.format("json")
            .schema(RAW_SCHEMA)
            .load(RAW_PATH)
            .where((F.col("ingest_date") >= F.lit(str(START))) &
                   (F.col("ingest_date") <= F.lit(str(END)))))

rows_read = raw.count()

bronze = (
    raw
    .withColumn("_ingest_ts",   F.current_timestamp())
    .withColumn("_source_file", F.input_file_name())
    .withColumn("_run_id",      F.lit(RUN_ID))
    .withColumn("_batch_id",    F.concat(F.lit(str(START)), F.lit("_"), F.lit(str(END))))
)

# -------------------------------------------------------------------------
# Write: partition-scoped overwrite for idempotency.
# -------------------------------------------------------------------------
if START == END:
    replace_clause = f"ingest_date = '{START}'"
else:
    replace_clause = f"ingest_date >= '{START}' AND ingest_date <= '{END}'"

(bronze.write.format("delta").mode("overwrite")
   .option("replaceWhere", replace_clause)
   .saveAsTable(TARGET_TABLE))

rows_written = bronze.count()

# -------------------------------------------------------------------------
# DQ gate (bronze): schema conformance + row count non-zero
# -------------------------------------------------------------------------
schema_ok = dict(bronze.dtypes) == {
    "order_id": "string", "customer_id": "string", "product_id": "string",
    "store_id": "string", "order_ts": "string", "quantity": "string",
    "unit_price": "string", "discount_pct": "string", "order_amount": "string",
    "status": "string", "ingest_date": "date", "_ingest_ts": "timestamp",
    "_source_file": "string", "_run_id": "string", "_batch_id": "string"
}
count_ok = rows_written > 0

dq_rows = [
    (RUN_ID, TARGET_TABLE, "schema_conformance", "fail", 0 if schema_ok else 1, schema_ok, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "row_count_positive", "fail", 0 if count_ok else 1, count_ok, dt.datetime.utcnow())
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
    "rows_written": rows_written,
    "date_range": [str(START), str(END)]
}))
