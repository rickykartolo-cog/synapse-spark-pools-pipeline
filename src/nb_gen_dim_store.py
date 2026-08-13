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
scale_tier = "s"
seed = 20260812
full_reload = "false"

# %%
# -------------------------------------------------------------------------
# nb_gen_dim_store
# Generate the store dimension. Full overwrite.
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_gen_dim_store")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_gold.dim_store"

SEED = int(seed)
TIER_MAP = {"xs": 10, "s": 100, "m": 1_000, "l": 10_000}
N_STORES = TIER_MAP.get(scale_tier, 100)

started_at = dt.datetime.utcnow()

REGIONS = ["north_america", "emea", "apac", "latam"]
COUNTRIES = ["US", "GB", "DE", "FR", "AU", "JP", "SG", "IN", "CA", "BR"]

partitions = max(1, min(8, math.ceil(N_STORES / 1_000)))

stores = (
    spark.range(0, N_STORES, step=1, numPartitions=partitions)
         .withColumnRenamed("id", "store_sk")
         .withColumn("store_id", F.col("store_sk") + F.lit(400_000_000))
)

stores = (
    stores
    .withColumn("h_region",   F.pmod(F.xxhash64(F.col("store_id"), F.lit(SEED + 1)), F.lit(len(REGIONS))).cast("int"))
    .withColumn("region",     F.element_at(F.array(*[F.lit(r) for r in REGIONS]), F.col("h_region") + 1))
    .withColumn("h_country",  F.pmod(F.xxhash64(F.col("store_id"), F.lit(SEED + 2)), F.lit(len(COUNTRIES))).cast("int"))
    .withColumn("country_code", F.element_at(F.array(*[F.lit(c) for c in COUNTRIES]), F.col("h_country") + 1))
    .withColumn("store_name", F.concat(F.lit("store_"), F.lpad(F.col("store_id").cast("string"), 10, "0")))
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_run_id",    F.lit(RUN_ID))
    .drop("h_region", "h_country")
)

unknown = spark.createDataFrame(
    [(-1, -1, "unknown_store", "unknown", "US", dt.datetime.utcnow(), RUN_ID)],
    "store_sk BIGINT, store_id BIGINT, store_name STRING, region STRING, country_code STRING, "
    "_ingest_ts TIMESTAMP, _run_id STRING")

stores = stores.unionByName(unknown)

(stores.write.format("delta").mode("overwrite")
   .option("overwriteSchema", "false")
   .saveAsTable(TARGET_TABLE))

rows_written = stores.count()

# DQ
total = spark.table(TARGET_TABLE).count()
distinct = spark.table(TARGET_TABLE).select("store_sk").distinct().count()
pk_ok = total == distinct and spark.table(TARGET_TABLE).where("store_sk IS NULL OR store_id IS NULL").count() == 0

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null_unique", "fail", 0 if pk_ok else 1, pk_ok, dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

if not pk_ok:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}")

# Audit + exit
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      TARGET_TABLE, None, 0, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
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
    "rows_written": rows_written
}))
