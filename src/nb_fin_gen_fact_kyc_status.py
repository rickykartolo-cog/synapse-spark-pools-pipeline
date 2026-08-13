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
load_date = "2023-01-01"
scale_tier = "s"
seed = 20260812

# %%
# -------------------------------------------------------------------------
# nb_fin_gen_fact_kyc_status
# Generate mock raw KYC status JSON files for fin_bronze.br_party_kyc_record.
# One record per party per KYC type for the requested load_date.
# Idempotency: the ingest_date partition is overwritten.
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F, types as T
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_gen_fact_kyc_status")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_PATH = f"{LAKE}/fin_bronze/party_kyc_record/_raw"

SEED = int(seed)
LOAD_DATE = dt.date.fromisoformat(load_date)

TIER_MAP = {"xs": 1_000, "s": 10_000, "m": 100_000, "l": 1_000_000}
N_PARTIES = TIER_MAP.get(scale_tier, 10_000)
N_KYC_TYPES = 4
N_RECORDS = N_PARTIES * N_KYC_TYPES

PARTY_BASE = 100_000_000
KYC_TYPES = ["identity", "address", "sanctions", "pep"]
STATUS_WEIGHTS = [("VERIFIED", 0.55), ("PENDING", 0.25), ("REJECTED", 0.12), ("EXPIRED", 0.08)]

started_at = dt.datetime.utcnow()

partitions = max(1, min(200, math.ceil(N_RECORDS / 50_000)))

records = (
    spark.range(0, N_RECORDS, step=1, numPartitions=partitions)
         .withColumnRenamed("id", "seq")
         .withColumn("party_idx", (F.col("seq") / F.lit(N_KYC_TYPES)).cast("long"))
         .withColumn("type_idx",  F.pmod(F.col("seq"), F.lit(N_KYC_TYPES)).cast("int"))
         .withColumn("party_id", (F.col("party_idx") + F.lit(PARTY_BASE)).cast("string"))
         .withColumn("kyc_type_code", F.element_at(F.array(*[F.lit(k) for k in KYC_TYPES]), F.col("type_idx") + 1))
)

def weighted_status_expr(u_col, weights):
    expr = F.lit(weights[-1][0])
    cum = 0.0
    for status, w in weights:
        cum += w
        expr = F.when(u_col < cum, F.lit(status)).otherwise(expr)
    return expr

records = (
    records
    .withColumn("u_status", F.pmod(F.xxhash64(F.col("party_id"), F.col("kyc_type_code"), F.lit(SEED + 1)), F.lit(1_000_000)) / F.lit(1_000_000.0))
    .withColumn("status", weighted_status_expr(F.col("u_status"), STATUS_WEIGHTS))
    .withColumn("check_offset", F.pmod(F.xxhash64(F.col("party_id"), F.col("kyc_type_code"), F.lit(SEED + 2)), F.lit(365)).cast("int"))
    .withColumn("checked_date", F.date_sub(F.lit(LOAD_DATE).cast("date"), F.col("check_offset")))
    .withColumn("ingest_date", F.lit(LOAD_DATE).cast("date"))
    .select("party_id", "kyc_type_code", "status", "checked_date", "ingest_date")
)

raw = records.select("party_id", "kyc_type_code", "status",
                     F.date_format("checked_date", "yyyy-MM-dd").alias("checked_date"))

day_path = f"{TARGET_PATH}/ingest_date={LOAD_DATE}"
(raw.write.format("json")
    .mode("overwrite")
    .option("compression", "gzip")
    .save(day_path))

total_rows = raw.count()

manifest = {
    "generator_version": "1.0.0",
    "generated_at_utc": dt.datetime.utcnow().isoformat() + "Z",
    "runtime": {"synapse_spark": "3.4", "spark": "3.4.1", "delta": "2.4.0", "python": "3.10"},
    "seed": SEED,
    "scale_tier": scale_tier,
    "n_parties": N_PARTIES,
    "n_records": total_rows,
    "load_date": str(LOAD_DATE)
}

mssparkutils.fs.put(f"{LAKE}/_control/manifest/{RUN_ID}_gen_fact_kyc_status.json",
                    json.dumps(manifest, indent=2), overwrite=True)

# -------------------------------------------------------------------------
# Audit + exit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      "fin_bronze/party_kyc_record/_raw", LOAD_DATE, 0, total_rows, 0, "SUCCEEDED", "", started_at, ended_at,
      (ended_at - started_at).total_seconds())],
    "run_id STRING, pipeline_job_id STRING, activity_run_id STRING, notebook_name STRING, pool_name STRING, "
    "target_table STRING, load_date DATE, rows_read BIGINT, rows_written BIGINT, rows_quarantined BIGINT, "
    "status STRING, error_message STRING, started_at TIMESTAMP, ended_at TIMESTAMP, duration_sec DOUBLE")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/run_audit"))

mssparkutils.notebook.exit(json.dumps({
    "status": "SUCCEEDED",
    "run_id": RUN_ID,
    "notebook": NOTEBOOK,
    "target_path": TARGET_PATH,
    "total_rows": total_rows,
    "load_date": str(LOAD_DATE)
}))
