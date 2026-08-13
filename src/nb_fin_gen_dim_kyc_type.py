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
load_date = "2023-01-01"

# %%
# -------------------------------------------------------------------------
# nb_fin_gen_dim_kyc_type
# Generate the small KYC type reference dimension (fin_gold.dim_kyc_type).
# Includes the four real types plus an unknown member (-1).
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_gen_dim_kyc_type")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "fin_gold.dim_kyc_type"

started_at = dt.datetime.utcnow()

rows = [
    (1, "identity",  "Identity Verification", "Government issued ID verification"),
    (2, "address",   "Address Verification",    "Proof of address document check"),
    (3, "sanctions", "Sanctions Screening",     "Screen against sanctions lists"),
    (4, "pep",       "PEP Screening",           "Politically exposed person check"),
    (-1, "unknown",  "Unknown",                 "Unknown or missing KYC type")
]

dim_kyc_type = (
    spark.createDataFrame(rows,
        "kyc_type_sk BIGINT, kyc_type_code STRING, kyc_type_name STRING, description STRING")
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_run_id",    F.lit(RUN_ID))
)

(dim_kyc_type.write.format("delta").mode("overwrite")
   .option("overwriteSchema", "false")
   .saveAsTable(TARGET_TABLE))

rows_written = dim_kyc_type.count()

# -------------------------------------------------------------------------
# DQ gate
# -------------------------------------------------------------------------
total = dim_kyc_type.count()
distinct_sk = dim_kyc_type.select("kyc_type_sk").distinct().count()
distinct_code = dim_kyc_type.select("kyc_type_code").distinct().count()
pk_ok = (total == distinct_sk) and (dim_kyc_type.where("kyc_type_sk IS NOT NULL").count() == total)
codes_ok = distinct_code == total

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null_unique", "fail", 0 if pk_ok else 1,   pk_ok,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "code_unique",        "fail", 0 if codes_ok else 1, codes_ok, dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

failures = [r for r in dq_rows if r[3] == "fail" and not r[5]]
if failures:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}: {failures}")

# -------------------------------------------------------------------------
# Audit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      TARGET_TABLE, None, 0, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
      (ended_at - started_at).total_seconds())],
    "run_id STRING, pipeline_job_id STRING, activity_run_id STRING, notebook_name STRING, pool_name STRING, "
    "target_table STRING, load_date DATE, rows_read BIGINT, rows_written BIGINT, rows_quarantined BIGINT, "
    "status STRING, error_message STRING, started_at TIMESTAMP, ended_at TIMESTAMP, duration_sec DOUBLE")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/run_audit"))

# -------------------------------------------------------------------------
# Exit
# -------------------------------------------------------------------------
mssparkutils.notebook.exit(json.dumps({
    "status": "SUCCEEDED",
    "run_id": RUN_ID,
    "notebook": NOTEBOOK,
    "target_table": TARGET_TABLE,
    "rows_written": rows_written
}))
