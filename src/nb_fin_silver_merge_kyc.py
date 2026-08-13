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
# nb_fin_silver_merge_kyc
# Bronze -> Silver: dedupe, type, conform, quarantine,
# MERGE on (party_id, kyc_type_code, checked_date).
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F, Window as W
from delta.tables import DeltaTable
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_silver_merge_kyc")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "fin_silver.sl_party_kyc_record"
QUARANTINE_PATH = f"{LAKE}/_quarantine/sl_party_kyc_record"

START = dt.date.fromisoformat(start_date)
END   = dt.date.fromisoformat(end_date)

VALID_KYC_TYPES = ["identity", "address", "sanctions", "pep"]
VALID_STATUSES = ["PENDING", "VERIFIED", "REJECTED", "EXPIRED"]

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Read bronze for the date window
# -------------------------------------------------------------------------
bronze = (spark.read.format("delta").load(f"{LAKE}/fin_bronze/party_kyc_record")
                .where((F.col("ingest_date") >= F.lit(str(START))) &
                       (F.col("ingest_date") <= F.lit(str(END)))))

rows_read = bronze.count()

# -------------------------------------------------------------------------
# Deduplicate by natural key, keep latest _ingest_ts
# -------------------------------------------------------------------------
dedup_w = W.partitionBy("party_id", "kyc_type_code", "checked_date").orderBy(F.col("_ingest_ts").desc())
clean = (bronze
    .withColumn("rn", F.row_number().over(dedup_w)).where("rn = 1").drop("rn")
    .withColumn("party_id",      F.trim(F.col("party_id")))
    .withColumn("kyc_type_code", F.lower(F.trim(F.col("kyc_type_code"))))
    .withColumn("status",        F.upper(F.trim(F.col("status"))))
    .withColumn("checked_date",  F.to_date(F.col("checked_date"), "yyyy-MM-dd"))
)

clean = (clean
    .withColumn("kyc_type_code", F.when(F.col("kyc_type_code").isin(VALID_KYC_TYPES), F.col("kyc_type_code")))
    .withColumn("status",        F.when(F.col("status").isin(VALID_STATUSES),       F.col("status")))
    .withColumn("_hash_diff",
                F.sha2(F.concat_ws("||",
                    F.coalesce(F.col("party_id"),      F.lit("")),
                    F.coalesce(F.col("kyc_type_code"), F.lit("")),
                    F.coalesce(F.col("status"),        F.lit("")),
                    F.coalesce(F.col("checked_date").cast("string"), F.lit(""))), 256))
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_run_id",    F.lit(RUN_ID))
    .select("party_id", "kyc_type_code", "status", "checked_date", "_hash_diff", "_ingest_ts", "_run_id")
)

# -------------------------------------------------------------------------
# Validate and split
# -------------------------------------------------------------------------
valid_expr = (
    "party_id IS NOT NULL AND party_id <> '' AND kyc_type_code IS NOT NULL "
    "AND status IS NOT NULL AND checked_date IS NOT NULL"
)

valid   = clean.where(valid_expr)
invalid = clean.join(valid.select("party_id", "kyc_type_code", "checked_date"),
                     ["party_id", "kyc_type_code", "checked_date"], "left_anti")

rows_quarantined = invalid.count()
if rows_quarantined > 0:
    (invalid
        .withColumn("_quarantine_reason", F.lit("null_key_or_invalid_kyc"))
        .withColumn("_run_id", F.lit(RUN_ID))
        .write.format("delta").mode("append").save(QUARANTINE_PATH))

# -------------------------------------------------------------------------
# MERGE valid into silver
# -------------------------------------------------------------------------
(DeltaTable.forName(spark, TARGET_TABLE).alias("t")
    .merge(valid.alias("s"),
           "t.party_id = s.party_id AND t.kyc_type_code = s.kyc_type_code AND t.checked_date = s.checked_date")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

rows_written = valid.count()

# -------------------------------------------------------------------------
# DQ gate
# -------------------------------------------------------------------------
target = spark.table(TARGET_TABLE)
total = target.count()
distinct = target.select("party_id", "kyc_type_code", "checked_date").distinct().count()
pk_unique = total == distinct
pk_not_null = target.where("party_id IS NOT NULL AND kyc_type_code IS NOT NULL AND checked_date IS NOT NULL").count() == total
status_ok = target.where("status IS NULL").count() == 0

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",  "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",    "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "status_not_null", "fail", 0 if status_ok else 1, status_ok, dt.datetime.utcnow())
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
    [("pl_fin_load", "sl_party_kyc_record", dt.datetime.utcnow(), str(END), dt.datetime.utcnow(), RUN_ID)],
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
