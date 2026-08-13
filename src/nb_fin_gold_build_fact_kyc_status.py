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
start_date = "2023-01-01"
end_date = "2023-01-01"

# %%
# -------------------------------------------------------------------------
# nb_fin_gold_build_fact_kyc_status
# Silver KYC records + dimensions -> fin_gold.fact_kyc_status.
# Idempotency: replaceWhere on the processed date_key range.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_gold_build_fact_kyc_status")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "fin_gold.fact_kyc_status"

START = dt.date.fromisoformat(start_date)
END   = dt.date.fromisoformat(end_date)
START_KEY = int(START.strftime("%Y%m%d"))
END_KEY   = int(END.strftime("%Y%m%d"))

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Dimensions
# -------------------------------------------------------------------------
party = (spark.table("fin_gold.dim_party")
              .where("_is_current = true")
              .select("party_id", "party_sk"))

kyc_type = (spark.table("fin_gold.dim_kyc_type")
                 .select("kyc_type_code", "kyc_type_sk"))

# -------------------------------------------------------------------------
# Read silver for the date window
# -------------------------------------------------------------------------
silver = (spark.read.format("delta").load(f"{LAKE}/fin_silver/party_kyc_record")
                .where((F.col("checked_date") >= F.lit(START)) &
                       (F.col("checked_date") <= F.lit(END))))

rows_read = silver.count()

# -------------------------------------------------------------------------
# Join to dimensions and project
# -------------------------------------------------------------------------
gold = (silver.alias("k")
    .join(party.alias("p"),   "party_id",      "left")
    .join(kyc_type.alias("t"), "kyc_type_code", "left")
    .select(
        F.date_format("k.checked_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.coalesce(F.col("p.party_sk"),    F.lit(-1)).alias("party_sk"),
        F.coalesce(F.col("t.kyc_type_sk"), F.lit(-1)).alias("kyc_type_sk"),
        F.col("k.status"),
        F.col("k.checked_date"),
        F.current_timestamp().alias("_ingest_ts"),
        F.lit(RUN_ID).alias("_run_id")
    )
)

# -------------------------------------------------------------------------
# Write with replaceWhere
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
distinct = target.select("date_key", "party_sk", "kyc_type_sk").distinct().count()
pk_unique = total == distinct
pk_not_null = target.where("date_key IS NOT NULL AND party_sk IS NOT NULL AND kyc_type_sk IS NOT NULL").count() == total
status_ok = target.where("status IS NULL").count() == 0
unknown_party    = target.where("party_sk = -1").count()
unknown_kyc_type = target.where("kyc_type_sk = -1").count()

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",    "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",      "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "status_not_null", "fail", 0 if status_ok else 1,  status_ok,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "unknown_party",  "warn", unknown_party,    unknown_party == 0,    dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "unknown_kyc_type", "warn", unknown_kyc_type, unknown_kyc_type == 0, dt.datetime.utcnow())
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
