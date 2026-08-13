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
null_email_rate = "0.02"
malformed_phone_rate = "0.01"
orphan_country_rate = "0.005"
invalid_dob_rate = "0.01"
duplicate_rate = "0.002"

# %%
# -------------------------------------------------------------------------
# nb_fin_gen_dim_party
# Generate fin_gold.dim_party (SCD Type 2 initial load) and the raw
# JSON source files that nb_fin_bronze_land_party consumes.
# Idempotency: full overwrite on the dimension; raw partition overwrite.
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F, types as T
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_gen_dim_party")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "fin_gold.dim_party"
RAW_PATH = f"{LAKE}/fin_bronze/party/_raw"

SEED = int(seed)
LOAD_DATE = dt.date.fromisoformat(load_date)
NULL_EMAIL_RATE = float(null_email_rate)
MALFORMED_PHONE_RATE = float(malformed_phone_rate)
ORPHAN_COUNTRY_RATE = float(orphan_country_rate)
INVALID_DOB_RATE = float(invalid_dob_rate)
DUPLICATE_RATE = float(duplicate_rate)

TIER_MAP = {"xs": 1_000, "s": 10_000, "m": 100_000, "l": 1_000_000}
N_PARTIES = TIER_MAP.get(scale_tier, 10_000)
PARTY_BASE = 100_000_000

SOURCE_SYSTEMS = ["crm", "onboarding", "branch", "mobile"]
SEGMENTS = ["retail", "private", "corporate", "wealth"]
COUNTRIES = ["US", "GB", "DE", "FR", "AU", "JP", "SG", "IN", "CA", "BR"]
FIRST = ["alpha", "beta", "gamma", "delta", "echo", "foxtrot", "golf", "hotel"]
LAST = ["north", "south", "east", "west", "central", "global", "prime", "next"]
CITIES = ["New York", "London", "Berlin", "Paris", "Sydney", "Tokyo", "Singapore", "Mumbai", "Toronto", "Sao Paulo"]

started_at = dt.datetime.utcnow()

partitions = max(1, min(32, math.ceil(N_PARTIES / 50_000)))

parties = (
    spark.range(0, N_PARTIES, step=1, numPartitions=partitions)
         .withColumnRenamed("id", "_seq")
         .withColumn("party_sk", F.col("_seq"))
         .withColumn("party_id", (F.col("_seq") + F.lit(PARTY_BASE)).cast("string"))
)

parties = (
    parties
    .withColumn("h_source", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 1)), F.lit(len(SOURCE_SYSTEMS))).cast("int"))
    .withColumn("source_system", F.element_at(F.array(*[F.lit(s) for s in SOURCE_SYSTEMS]), F.col("h_source") + 1))
    .withColumn("h_first", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 2)), F.lit(len(FIRST))).cast("int"))
    .withColumn("h_last",  F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 3)), F.lit(len(LAST))).cast("int"))
    .withColumn("name",
                F.concat(
                    F.element_at(F.array(*[F.lit(f) for f in FIRST]), F.col("h_first") + 1),
                    F.lit(" "),
                    F.element_at(F.array(*[F.lit(l) for l in LAST]), F.col("h_last") + 1),
                    F.lit(" "),
                    F.col("party_id")))
    .withColumn("email", F.concat(F.lit("party"), F.col("party_id"), F.lit("@example.com")))
    .withColumn("phone_num", (F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 4)), F.lit(999_999_999)) + F.lit(1)).cast("int"))
    .withColumn("phone", F.concat(F.lit("+1-"), F.lpad(F.col("phone_num").cast("string"), 9, "0")))
    .withColumn("dob_days", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 5)), F.lit(17000)).cast("int"))
    .withColumn("date_of_birth", F.date_add(F.lit("1960-01-01").cast("date"), F.col("dob_days")))
    .withColumn("h_country", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 6)), F.lit(len(COUNTRIES))).cast("int"))
    .withColumn("country_code", F.element_at(F.array(*[F.lit(c) for c in COUNTRIES]), F.col("h_country") + 1))
    .withColumn("h_seg", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 7)), F.lit(len(SEGMENTS))).cast("int"))
    .withColumn("segment", F.element_at(F.array(*[F.lit(s) for s in SEGMENTS]), F.col("h_seg") + 1))
    .withColumn("h_city", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 8)), F.lit(len(CITIES))).cast("int"))
    .withColumn("city", F.element_at(F.array(*[F.lit(c) for c in CITIES]), F.col("h_city") + 1))
    .withColumn("address_json",
                F.concat(F.lit('{"city":"'), F.col("city"),
                         F.lit('","country":"'), F.col("country_code"), F.lit('"}')))
    .drop("h_source", "h_first", "h_last", "phone_num", "dob_days", "h_country", "h_seg", "h_city", "_seq")
)

# -------------------------------------------------------------------------
# Build the clean gold dimension (SCD2 initial load)
# -------------------------------------------------------------------------
dim_party = (
    parties
    .select("party_sk", "party_id", "name", "email", "phone", "date_of_birth",
            "country_code", "segment")
    .withColumn("_valid_from", F.lit(LOAD_DATE))
    .withColumn("_valid_to",   F.lit(dt.date(9999, 12, 31)))
    .withColumn("_is_current", F.lit(True))
    .withColumn("_hash_diff",
                F.sha2(F.concat_ws("||",
                    F.coalesce(F.col("name"),          F.lit("")),
                    F.coalesce(F.col("email"),         F.lit("")),
                    F.coalesce(F.col("phone"),         F.lit("")),
                    F.coalesce(F.col("date_of_birth").cast("string"), F.lit("")),
                    F.coalesce(F.col("country_code"),  F.lit("")),
                    F.coalesce(F.col("segment"),       F.lit(""))), 256))
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_run_id",    F.lit(RUN_ID))
)

unknown = spark.createDataFrame(
    [(-1, "-1", "unknown", "unknown@example.com", "unknown", dt.date(1900, 1, 1),
      "US", "unknown", dt.date(1900, 1, 1), dt.date(9999, 12, 31), True,
      "unknown_hash", dt.datetime.utcnow(), RUN_ID)],
    "party_sk BIGINT, party_id STRING, name STRING, email STRING, phone STRING, date_of_birth DATE, "
    "country_code STRING, segment STRING, _valid_from DATE, _valid_to DATE, _is_current BOOLEAN, "
    "_hash_diff STRING, _ingest_ts TIMESTAMP, _run_id STRING")

dim_party = dim_party.unionByName(unknown)

(dim_party.write.format("delta").mode("overwrite")
   .option("overwriteSchema", "false")
   .saveAsTable(TARGET_TABLE))

# -------------------------------------------------------------------------
# Build the raw bronze source JSON with realistic defects
# -------------------------------------------------------------------------
raw = (
    parties
    .select("party_id", "source_system", "name", "email", "phone",
            "address_json", "date_of_birth", "country_code", "segment")
    .withColumn("raw_name", F.col("name"))
    .withColumn("raw_address_json", F.col("address_json"))
    .withColumn("u_email", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 10)), F.lit(1_000_000)) / F.lit(1_000_000.0))
    .withColumn("raw_email", F.when(F.col("u_email") < NULL_EMAIL_RATE, F.lit(None)).otherwise(F.col("email")))
    .withColumn("u_phone", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 11)), F.lit(1_000_000)) / F.lit(1_000_000.0))
    .withColumn("raw_phone", F.when(F.col("u_phone") < MALFORMED_PHONE_RATE,
                                     F.concat(F.lit("  "), F.col("phone"), F.lit("  ")))
                               .otherwise(F.col("phone")))
    .withColumn("u_dob", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 12)), F.lit(1_000_000)) / F.lit(1_000_000.0))
    .withColumn("raw_date_of_birth",
                F.when(F.col("u_dob") < INVALID_DOB_RATE, F.lit("INVALID"))
                 .otherwise(F.date_format(F.col("date_of_birth"), "yyyy-MM-dd")))
    .withColumn("u_country", F.pmod(F.xxhash64(F.col("party_id"), F.lit(SEED + 13)), F.lit(1_000_000)) / F.lit(1_000_000.0))
    .withColumn("raw_country_code", F.when(F.col("u_country") < ORPHAN_COUNTRY_RATE, F.lit("ZZ"))
                                     .otherwise(F.col("country_code")))
    .withColumn("raw_segment", F.col("segment"))
    .withColumnRenamed("address_json", "raw_address_json")
    .select("party_id", "source_system", "raw_name", "raw_email", "raw_phone",
            "raw_address_json", "raw_date_of_birth", "raw_country_code", "raw_segment")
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
total = dim_party.count()
distinct_sk = dim_party.select("party_sk").distinct().count()
pk_not_null = dim_party.where("party_sk IS NOT NULL AND party_id IS NOT NULL").count() == total
pk_unique = total == distinct_sk
scd2_current = dim_party.where("_is_current = true").select("party_id").distinct().count()
scd2_ok = scd2_current == N_PARTIES + 1  # includes unknown

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",    "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",      "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "scd2_one_current", "fail", 0 if scd2_ok else 1,    scd2_ok,     dt.datetime.utcnow())
]
(spark.createDataFrame(dq_rows,
    "run_id STRING, table_name STRING, rule STRING, severity STRING, bad_rows BIGINT, passed BOOLEAN, checked_at TIMESTAMP")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/dq_results"))

failures = [r for r in dq_rows if r[3] == "fail" and not r[5]]
if failures:
    raise Exception(f"DQ gate failed for {TARGET_TABLE}: {failures}")

rows_written = dim_party.count()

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
