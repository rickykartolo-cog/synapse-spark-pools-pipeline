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
load_date = "2026-08-01"
update_rate = "0.05"

# %%
# -------------------------------------------------------------------------
# nb_gold_apply_customer_updates
# Generate daily customer attribute changes and apply SCD Type 2 close-and-insert.
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F, Window as W
from delta.tables import DeltaTable
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_gold_apply_customer_updates")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "sales_gold.dim_customer"

SEED = int(seed)
LOAD_DATE = dt.date.fromisoformat(load_date)
UPDATE_RATE = float(update_rate)

TIER_CUSTOMERS = {"xs": 1_000, "s": 10_000, "m": 100_000, "l": 1_000_000}
N_CUSTOMERS = TIER_CUSTOMERS.get(scale_tier, 10_000)
N_UPDATES = max(1, int(N_CUSTOMERS * UPDATE_RATE))

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Generate changed source rows for existing customers.
# -------------------------------------------------------------------------
updates = (
    spark.range(0, N_UPDATES, step=1, numPartitions=max(1, min(16, N_UPDATES // 1000)))
         .withColumnRenamed("id", "seq")
         .withColumn("customer_id", F.lit(100_000_000) + F.pmod(F.xxhash64(F.col("seq"), F.lit(SEED + 700)), F.lit(N_CUSTOMERS)).cast("bigint"))
)

COUNTRIES = ["US", "GB", "DE", "FR", "AU", "JP", "SG", "IN", "CA", "BR"]
SEGMENTS = ["enterprise", "mid_market", "smb", "consumer"]

updates = (
    updates
    .withColumn("h_country",  F.pmod(F.xxhash64(F.col("customer_id"), F.lit(SEED + 701)), F.lit(len(COUNTRIES))).cast("int"))
    .withColumn("country_code", F.element_at(F.array(*[F.lit(c) for c in COUNTRIES]), F.col("h_country") + 1))
    .withColumn("h_seg",      F.pmod(F.xxhash64(F.col("customer_id"), F.lit(SEED + 702)), F.lit(len(SEGMENTS))).cast("int"))
    .withColumn("segment",    F.element_at(F.array(*[F.lit(s) for s in SEGMENTS]), F.col("h_seg") + 1))
    .withColumn("email",      F.concat(F.lit("user"), F.col("customer_id").cast("string"), F.lit("@example.com")))
    .withColumn("name",       F.concat(F.lit("updated_"), F.col("customer_id").cast("string")))
    .withColumn("signup_date", F.col("customer_id"))  # placeholder, replaced by current dim
    .drop("h_country", "h_seg")
)

# Pull current attributes for the changed customers to preserve signup_date
current = (spark.table(TARGET_TABLE)
                .where("_is_current = true")
                .select("customer_id", "name", "email", "segment", "country_code", "signup_date"))

# Update only the segment/country with a new name; keep signup_date
src = (updates
    .join(current, "customer_id", "inner")
    .drop(updates["signup_date"])
    .withColumn("_hash_diff",
                F.sha2(F.concat_ws("||",
                    F.coalesce(F.col("name"),        F.lit("")),
                    F.coalesce(F.col("email"),       F.lit("")),
                    F.coalesce(F.col("segment"),     F.lit("")),
                    F.coalesce(F.col("country_code"),F.lit("")),
                    F.coalesce(F.col("signup_date").cast("string"), F.lit(""))), 256))
    .select("customer_id", "name", "email", "segment", "country_code", "signup_date", "_hash_diff")
)

# -------------------------------------------------------------------------
# SCD2 close existing rows where hash changed
# -------------------------------------------------------------------------
tgt = DeltaTable.forName(spark, TARGET_TABLE)

(tgt.alias("t").merge(
        src.alias("s"),
        "t.customer_id = s.customer_id AND t._is_current = true")
    .whenMatchedUpdate(
        condition="t._hash_diff <> s._hash_diff",
        set={"_is_current": F.lit(False),
             "_valid_to":   F.lit(LOAD_DATE)})
    .execute())

# -------------------------------------------------------------------------
# Insert new versions and brand-new customers
# -------------------------------------------------------------------------
current_after = (spark.table(TARGET_TABLE)
                      .where("_is_current = true")
                      .select("customer_id", "_hash_diff"))

max_sk_row = spark.table(TARGET_TABLE).select(F.max("customer_sk").alias("m")).head()
max_sk = max_sk_row["m"] if max_sk_row and max_sk_row["m"] is not None else 0

insert_w = W.orderBy("customer_id")
to_insert = (src.join(current_after, "customer_id", "left_anti")
                .withColumn("rn", F.row_number().over(insert_w))
                .withColumn("customer_sk", (F.lit(max_sk) + F.col("rn")).cast("bigint"))
                .drop("rn")
                .withColumn("_valid_from", F.lit(LOAD_DATE))
                .withColumn("_valid_to",   F.lit(dt.date(9999, 12, 31)))
                .withColumn("_is_current", F.lit(True))
                .withColumn("_ingest_ts",  F.current_timestamp())
                .withColumn("_run_id",     F.lit(RUN_ID))
                .select("customer_sk", "customer_id", "name", "email", "segment", "country_code",
                        "signup_date", "_valid_from", "_valid_to", "_is_current", "_hash_diff", "_ingest_ts", "_run_id"))

(to_insert.write.format("delta").mode("append").saveAsTable(TARGET_TABLE))

rows_written = to_insert.count()

# DQ
total = spark.table(TARGET_TABLE).count()
distinct_current = (spark.table(TARGET_TABLE).where("_is_current = true")
                        .select("customer_id").distinct().count())
pk_ok = total == spark.table(TARGET_TABLE).select("customer_sk").distinct().count()
scd2_ok = distinct_current == N_CUSTOMERS + 1  # includes unknown

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_unique", "fail", 0 if pk_ok else 1, pk_ok, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "scd2_one_current", "fail", 0 if scd2_ok else 1, scd2_ok, dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

failures = [r for r in dq_rows if r[3] == "fail" and not r[5]]
if failures:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}: {failures}")

# Audit + exit
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      TARGET_TABLE, LOAD_DATE, N_UPDATES, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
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
