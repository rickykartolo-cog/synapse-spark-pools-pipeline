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
load_date = "2023-01-01"
full_reload = "false"

# %%
# -------------------------------------------------------------------------
# nb_gen_dim_customer
# Generate the customer dimension (SCD Type 2 initial load).
# Idempotency: full overwrite with an explicit mode("overwrite").
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F, types as T
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_gen_dim_customer")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_gold.dim_customer"

SEED = int(seed)
LOAD_DATE = dt.date.fromisoformat(load_date)

TIER_MAP = {"xs": 1_000, "s": 10_000, "m": 100_000, "l": 1_000_000}
N_CUSTOMERS = TIER_MAP.get(scale_tier, 10_000)

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Reference vocabularies
# -------------------------------------------------------------------------
SEGMENTS = ["enterprise", "mid_market", "smb", "consumer"]
COUNTRIES = ["US", "GB", "DE", "FR", "AU", "JP", "SG", "IN", "CA", "BR"]
FIRST = ["alpha", "beta", "gamma", "delta", "echo", "foxtrot", "golf", "hotel"]
LAST  = ["north", "south", "east", "west", "central", "global", "prime", "next"]

# -------------------------------------------------------------------------
# Generate customers with spark.range (deterministic, distributed).
# customer_id key space: 100_000_000 – 199_999_999
# -------------------------------------------------------------------------
partitions = max(1, min(32, math.ceil(N_CUSTOMERS / 50_000)))

customers = (
    spark.range(0, N_CUSTOMERS, step=1, numPartitions=partitions)
         .withColumnRenamed("id", "_sk")
         .withColumn("customer_id", F.col("_sk") + F.lit(100_000_000))
)

# Hash-based attribute derivation
customers = (
    customers
    .withColumn("h_seg",   F.pmod(F.xxhash64(F.col("customer_id"), F.lit(SEED + 1)), F.lit(len(SEGMENTS))).cast("int"))
    .withColumn("segment", F.element_at(F.array(*[F.lit(s) for s in SEGMENTS]), F.col("h_seg") + 1))
    .withColumn("h_country", F.pmod(F.xxhash64(F.col("customer_id"), F.lit(SEED + 2)), F.lit(len(COUNTRIES))).cast("int"))
    .withColumn("country_code", F.element_at(F.array(*[F.lit(c) for c in COUNTRIES]), F.col("h_country") + 1))
    .withColumn("h_first", F.pmod(F.xxhash64(F.col("customer_id"), F.lit(SEED + 3)), F.lit(len(FIRST))).cast("int"))
    .withColumn("h_last",  F.pmod(F.xxhash64(F.col("customer_id"), F.lit(SEED + 4)), F.lit(len(LAST))).cast("int"))
    .withColumn("name", F.concat(
        F.element_at(F.array(*[F.lit(f) for f in FIRST]), F.col("h_first") + 1),
        F.lit("_"),
        F.element_at(F.array(*[F.lit(l) for l in LAST]),  F.col("h_last")  + 1),
        F.lit("_"),
        F.col("customer_id").cast("string")))
    .withColumn("email", F.concat(F.lit("user"), F.col("customer_id").cast("string"), F.lit("@example.com")))
    .withColumn("signup_days", F.pmod(F.xxhash64(F.col("customer_id"), F.lit(SEED + 5)), F.lit(900)).cast("int"))
    .withColumn("signup_date", F.date_add(F.lit("2020-01-01").cast("date"), F.col("signup_days")))
    .drop("h_seg", "h_country", "h_first", "h_last", "signup_days")
)

# -------------------------------------------------------------------------
# SCD Type 2 columns
# -------------------------------------------------------------------------
customers = (
    customers
    .withColumn("customer_sk", F.col("_sk"))
    .withColumn("_valid_from", F.col("signup_date"))
    .withColumn("_valid_to",   F.lit(dt.date(9999, 12, 31)))
    .withColumn("_is_current", F.lit(True))
    .withColumn("_hash_diff",
                F.sha2(F.concat_ws("||",
                    F.coalesce(F.col("name"),        F.lit("")),
                    F.coalesce(F.col("email"),       F.lit("")),
                    F.coalesce(F.col("segment"),     F.lit("")),
                    F.coalesce(F.col("country_code"),F.lit("")),
                    F.coalesce(F.col("signup_date").cast("string"), F.lit(""))), 256))
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_run_id",    F.lit(RUN_ID))
    .drop("_sk")
)

# -------------------------------------------------------------------------
# Unknown member (sk = -1, customer_id = -1)
# -------------------------------------------------------------------------
unknown = spark.createDataFrame(
    [(-1, -1, "unknown", "unknown@example.com", "unknown", "US",
       dt.date(1900, 1, 1), dt.date(1900, 1, 1), dt.date(9999, 12, 31), True,
       "unknown_hash", dt.datetime.utcnow(), RUN_ID)],
    "customer_sk BIGINT, customer_id BIGINT, name STRING, email STRING, segment STRING, "
    "country_code STRING, signup_date DATE, _valid_from DATE, _valid_to DATE, _is_current BOOLEAN, "
    "_hash_diff STRING, _ingest_ts TIMESTAMP, _run_id STRING")

customers = customers.unionByName(unknown)

# -------------------------------------------------------------------------
# Write: full overwrite for initial dimension load.
# -------------------------------------------------------------------------
(customers.write.format("delta").mode("overwrite")
   .option("overwriteSchema", "false")
   .saveAsTable(TARGET_TABLE))

rows_written = customers.count()

# -------------------------------------------------------------------------
# DQ gate
# -------------------------------------------------------------------------
total = spark.table(TARGET_TABLE).count()
distinct_sk = spark.table(TARGET_TABLE).select("customer_sk").distinct().count()
pk_not_null = spark.table(TARGET_TABLE).where("customer_sk IS NOT NULL AND customer_id IS NOT NULL").count() == total
pk_unique = total == distinct_sk

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",  "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",    "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow())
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
