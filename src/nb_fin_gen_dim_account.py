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
null_currency_rate = "0.02"
orphan_party_rate = "0.005"
invalid_date_rate = "0.01"
duplicate_rate = "0.002"

# %%
# -------------------------------------------------------------------------
# nb_fin_gen_dim_account
# Generate fin_gold.dim_account (SCD Type 2 initial load) and the raw
# JSON source files for nb_fin_bronze_land_account.
# Idempotency: full overwrite on the dimension; raw partition overwrite.
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F, types as T
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_gen_dim_account")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "fin_gold.dim_account"
RAW_PATH = f"{LAKE}/fin_bronze/party_account/_raw"

SEED = int(seed)
LOAD_DATE = dt.date.fromisoformat(load_date)
NULL_CURRENCY_RATE = float(null_currency_rate)
ORPHAN_PARTY_RATE = float(orphan_party_rate)
INVALID_DATE_RATE = float(invalid_date_rate)
DUPLICATE_RATE = float(duplicate_rate)

TIER_MAP = {"xs": 1_000, "s": 10_000, "m": 100_000, "l": 1_000_000}
N_PARTIES = TIER_MAP.get(scale_tier, 10_000)
N_ACCOUNTS = int(N_PARTIES * 1.5)

PARTY_BASE = 100_000_000
ACCOUNT_BASE = 200_000_000

ACCOUNT_TYPES = ["checking", "savings", "credit", "loan", "investment"]
CURRENCIES = ["USD", "EUR", "GBP", "JPY", "SGD"]
STATUSES = ["active", "closed", "suspended", "dormant"]

started_at = dt.datetime.utcnow()

partitions = max(1, min(32, math.ceil(N_ACCOUNTS / 50_000)))

accounts = (
    spark.range(0, N_ACCOUNTS, step=1, numPartitions=partitions)
         .withColumnRenamed("id", "_seq")
         .withColumn("account_sk", F.col("_seq"))
         .withColumn("account_id", (F.col("_seq") + F.lit(ACCOUNT_BASE)).cast("string"))
)

# -------------------------------------------------------------------------
# Assign each account to a party using a deterministic hash.
# -------------------------------------------------------------------------
accounts = (
    accounts
    .withColumn("party_idx", F.pmod(F.xxhash64(F.col("account_id"), F.lit(SEED + 1)), F.lit(N_PARTIES)))
    .withColumn("party_id", (F.col("party_idx") + F.lit(PARTY_BASE)).cast("string"))
)

# -------------------------------------------------------------------------
# Link to dim_party current to set party_sk.
# -------------------------------------------------------------------------
party = (spark.table("fin_gold.dim_party")
              .where("_is_current = true")
              .select("party_id", "party_sk"))

accounts = accounts.join(party, "party_id", "left")

# -------------------------------------------------------------------------
# Account attributes
# -------------------------------------------------------------------------
accounts = (
    accounts
    .withColumn("h_type", F.pmod(F.xxhash64(F.col("account_id"), F.lit(SEED + 2)), F.lit(len(ACCOUNT_TYPES))).cast("int"))
    .withColumn("account_type", F.element_at(F.array(*[F.lit(t) for t in ACCOUNT_TYPES]), F.col("h_type") + 1))
    .withColumn("h_cur", F.pmod(F.xxhash64(F.col("account_id"), F.lit(SEED + 3)), F.lit(len(CURRENCIES))).cast("int"))
    .withColumn("currency_code", F.element_at(F.array(*[F.lit(c) for c in CURRENCIES]), F.col("h_cur") + 1))
    .withColumn("h_status", F.pmod(F.xxhash64(F.col("account_id"), F.lit(SEED + 4)), F.lit(len(STATUSES))).cast("int"))
    .withColumn("status", F.element_at(F.array(*[F.lit(s) for s in STATUSES]), F.col("h_status") + 1))
    .withColumn("open_days", F.pmod(F.xxhash64(F.col("account_id"), F.lit(SEED + 5)), F.lit(3650)).cast("int"))
    .withColumn("open_date", F.date_sub(F.lit(LOAD_DATE).cast("date"), F.col("open_days")))
    .drop("h_type", "h_cur", "h_status", "open_days", "party_idx", "_seq")
)

# -------------------------------------------------------------------------
# Gold dimension (SCD2 initial load)
# -------------------------------------------------------------------------
dim_account = (
    accounts
    .select("account_sk", "account_id", "party_id", "party_sk", "account_type",
            "currency_code", "status", "open_date")
    .withColumn("_valid_from", F.lit(LOAD_DATE))
    .withColumn("_valid_to",   F.lit(dt.date(9999, 12, 31)))
    .withColumn("_is_current", F.lit(True))
    .withColumn("_hash_diff",
                F.sha2(F.concat_ws("||",
                    F.coalesce(F.col("account_id"),    F.lit("")),
                    F.coalesce(F.col("party_id"),      F.lit("")),
                    F.coalesce(F.col("account_type"),  F.lit("")),
                    F.coalesce(F.col("currency_code"), F.lit("")),
                    F.coalesce(F.col("status"),        F.lit("")),
                    F.coalesce(F.col("open_date").cast("string"), F.lit(""))), 256))
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_run_id",    F.lit(RUN_ID))
)

unknown = spark.createDataFrame(
    [(-1, "-1", "-1", -1, "unknown", "USD", "unknown", dt.date(1900, 1, 1),
      dt.date(1900, 1, 1), dt.date(9999, 12, 31), True,
      "unknown_hash", dt.datetime.utcnow(), RUN_ID)],
    "account_sk BIGINT, account_id STRING, party_id STRING, party_sk BIGINT, account_type STRING, "
    "currency_code STRING, status STRING, open_date DATE, _valid_from DATE, _valid_to DATE, _is_current BOOLEAN, "
    "_hash_diff STRING, _ingest_ts TIMESTAMP, _run_id STRING")

dim_account = dim_account.unionByName(unknown)

(dim_account.write.format("delta").mode("overwrite")
   .option("overwriteSchema", "false")
   .saveAsTable(TARGET_TABLE))

# -------------------------------------------------------------------------
# Raw bronze source with realistic defects
# -------------------------------------------------------------------------
raw = (
    accounts
    .select("party_id", "account_id", "account_type", "currency_code", "status", "open_date")
    .withColumn("u_cur", F.pmod(F.xxhash64(F.col("account_id"), F.lit(SEED + 10)), F.lit(1_000_000)) / F.lit(1_000_000.0))
    .withColumn("currency_code", F.when(F.col("u_cur") < NULL_CURRENCY_RATE, F.lit(None)).otherwise(F.col("currency_code")))
    .withColumn("u_party", F.pmod(F.xxhash64(F.col("account_id"), F.lit(SEED + 11)), F.lit(1_000_000)) / F.lit(1_000_000.0))
    .withColumn("party_id", F.when(F.col("u_party") < ORPHAN_PARTY_RATE,
                                   (F.col("party_id").cast("bigint") + F.lit(900_000_000)).cast("string"))
                           .otherwise(F.col("party_id")))
    .withColumn("u_date", F.pmod(F.xxhash64(F.col("account_id"), F.lit(SEED + 12)), F.lit(1_000_000)) / F.lit(1_000_000.0))
    .withColumn("open_date",
                F.when(F.col("u_date") < INVALID_DATE_RATE, F.lit("NOT_A_DATE"))
                 .otherwise(F.date_format(F.col("open_date"), "yyyy-MM-dd")))
    .select("party_id", "account_id", "account_type", "currency_code", "status", "open_date")
)

if DUPLICATE_RATE > 0:
    dup_sample = raw.sample(False, DUPLICATE_RATE, seed=SEED + 20)
    raw = raw.unionByName(dup_sample)

raw_day_path = f"{RAW_PATH}/ingest_date={LOAD_DATE}"
(raw.write.format("json")
    .mode("overwrite")
    .option("compression", "gzip")
    .save(raw_day_path))

# -------------------------------------------------------------------------
# DQ gate (gold dimension)
# -------------------------------------------------------------------------
total = dim_account.count()
distinct_sk = dim_account.select("account_sk").distinct().count()
pk_not_null = dim_account.where("account_sk IS NOT NULL AND account_id IS NOT NULL").count() == total
pk_unique = total == distinct_sk
party_linked = dim_account.where("party_sk IS NULL").count()

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",  "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",    "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "party_linked", "fail", party_linked,            party_linked == 0, dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

failures = [r for r in dq_rows if r[3] == "fail" and not r[5]]
if failures:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}: {failures}")

rows_written = dim_account.count()

# -------------------------------------------------------------------------
# Audit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      TARGET_TABLE, LOAD_DATE, 0, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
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
    "rows_written": rows_written,
    "raw_path": raw_day_path
}))
