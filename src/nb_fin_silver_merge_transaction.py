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
start_date = "2023-01-01"
end_date = "2023-01-01"

# %%
# -------------------------------------------------------------------------
# nb_fin_silver_merge_transaction
# Bronze -> Silver: dedupe, type, conform, quarantine, MERGE on transaction_id.
# Quarantine bad rows: negative amount, null account, invalid status.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F, Window as W
from delta.tables import DeltaTable
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_silver_merge_transaction")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "fin_silver.sl_account_transaction"
QUARANTINE_PATH = f"{LAKE}/_quarantine/sl_account_transaction"

START = dt.date.fromisoformat(start_date)
END   = dt.date.fromisoformat(end_date)

VALID_TYPES = ["credit", "debit", "transfer", "fee"]
VALID_STATUSES = ["POSTED", "PENDING", "FAILED", "REVERSED"]
VALID_CURRENCIES = ["USD", "EUR", "GBP", "JPY", "SGD"]

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Read bronze for the date window
# -------------------------------------------------------------------------
bronze = (spark.read.format("delta").load(f"{LAKE}/fin_bronze/account_transaction")
                .where((F.col("ingest_date") >= F.lit(str(START))) &
                       (F.col("ingest_date") <= F.lit(str(END)))))

rows_read = bronze.count()

# -------------------------------------------------------------------------
# Deduplicate by transaction_id
# -------------------------------------------------------------------------
dedup_w = W.partitionBy("transaction_id").orderBy(F.col("_ingest_ts").desc())
clean = (bronze
    .withColumn("rn", F.row_number().over(dedup_w)).where("rn = 1").drop("rn")
    .withColumn("account_id",       F.trim(F.col("account_id")))
    .withColumn("transaction_id",   F.trim(F.col("transaction_id")))
    .withColumn("transaction_type", F.lower(F.trim(F.col("transaction_type"))))
    .withColumn("currency_code",    F.upper(F.trim(F.col("currency_code"))))
    .withColumn("status",           F.upper(F.trim(F.col("status"))))
    .withColumn("amount",           F.col("amount").cast("decimal(18,2)"))
    .withColumn("transaction_ts",   F.to_timestamp("transaction_ts"))
)

clean = (clean
    .withColumn("transaction_type", F.when(F.col("transaction_type").isin(VALID_TYPES),     F.col("transaction_type")))
    .withColumn("currency_code",    F.when(F.col("currency_code").isin(VALID_CURRENCIES),   F.col("currency_code")))
    .withColumn("status",           F.when(F.col("status").isin(VALID_STATUSES),            F.col("status")))
    .withColumn("_hash_diff",
                F.sha2(F.concat_ws("||",
                    F.coalesce(F.col("account_id"),       F.lit("")),
                    F.coalesce(F.col("transaction_id"),   F.lit("")),
                    F.coalesce(F.col("transaction_type"), F.lit("")),
                    F.coalesce(F.col("amount").cast("string"),      F.lit("")),
                    F.coalesce(F.col("currency_code"),    F.lit("")),
                    F.coalesce(F.col("transaction_ts").cast("string"), F.lit("")),
                    F.coalesce(F.col("status"),           F.lit(""))), 256))
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_run_id",    F.lit(RUN_ID))
    .select("account_id", "transaction_id", "transaction_type", "amount",
            "currency_code", "transaction_ts", "status", "_hash_diff", "_ingest_ts", "_run_id")
)

# -------------------------------------------------------------------------
# Validate and split
# -------------------------------------------------------------------------
valid_expr = (
    "account_id IS NOT NULL AND account_id <> '' AND transaction_id IS NOT NULL AND transaction_id <> '' "
    "AND transaction_type IS NOT NULL AND amount IS NOT NULL AND amount >= 0 "
    "AND status IS NOT NULL AND currency_code IS NOT NULL"
)

valid   = clean.where(valid_expr)
invalid = clean.join(valid.select("transaction_id"), "transaction_id", "left_anti")

rows_quarantined = invalid.count()
if rows_quarantined > 0:
    (invalid
        .withColumn("_quarantine_reason", F.lit("null_key_or_negative_amount_or_invalid_status"))
        .withColumn("_run_id", F.lit(RUN_ID))
        .write.format("delta").mode("append").save(QUARANTINE_PATH))

# -------------------------------------------------------------------------
# MERGE valid into silver
# -------------------------------------------------------------------------
(DeltaTable.forName(spark, TARGET_TABLE).alias("t")
    .merge(valid.alias("s"), "t.transaction_id = s.transaction_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

rows_written = valid.count()

# -------------------------------------------------------------------------
# DQ gate
# -------------------------------------------------------------------------
target = spark.table(TARGET_TABLE)
total = target.count()
distinct = target.select("transaction_id").distinct().count()
pk_unique = total == distinct
pk_not_null = target.where("transaction_id IS NOT NULL").count() == total
amount_ok = target.where("amount IS NOT NULL AND amount >= 0").count() == total
status_ok = target.where("status IS NULL").count() == 0

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",       "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",         "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "amount_non_negative", "fail", 0 if amount_ok else 1,  amount_ok,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "status_not_null",   "fail", 0 if status_ok else 1,    status_ok,   dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

failures = [r for r in dq_rows if r[3] == "fail" and not r[5]]
if failures:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}: {failures}")

# -------------------------------------------------------------------------
# Watermark
# -------------------------------------------------------------------------
watermark_src = spark.createDataFrame(
    [("pl_fin_load", "sl_account_transaction", dt.datetime.utcnow(), str(END), dt.datetime.utcnow(), RUN_ID)],
    "pipeline_name STRING, entity_name STRING, watermark_ts TIMESTAMP, watermark_val STRING, updated_at TIMESTAMP, updated_by_run STRING")
(DeltaTable.forName(spark, "control.ctl_watermark").alias("t")
    .merge(watermark_src.alias("s"), "t.pipeline_name = s.pipeline_name AND t.entity_name = s.entity_name")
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
