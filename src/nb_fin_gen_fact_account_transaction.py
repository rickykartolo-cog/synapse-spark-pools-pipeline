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
start_date = "2023-01-01"
end_date = "2023-01-01"
base_date = "2023-01-01"
scale_tier = "s"
seed = 20260812
null_rate = "0.02"
duplicate_rate = "0.005"
orphan_fk_rate = "0.002"
negative_amount_rate = "0.002"
invalid_status_rate = "0.001"

# %%
# -------------------------------------------------------------------------
# nb_fin_gen_fact_account_transaction
# Generate mock raw account-transaction JSON files for fin_bronze.
# Per-day id spaces advance from base_date to avoid collisions.
# Idempotency: each ingest_date partition is overwritten.
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F, types as T
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_gen_fact_account_transaction")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_PATH = f"{LAKE}/fin_bronze/account_transaction/_raw"

SEED = int(seed)
START = dt.date.fromisoformat(start_date)
END   = dt.date.fromisoformat(end_date)
BASE  = dt.date.fromisoformat(base_date)
NULL_RATE = float(null_rate)
DUPLICATE_RATE = float(duplicate_rate)
ORPHAN_FK_RATE = float(orphan_fk_rate)
NEGATIVE_AMOUNT_RATE = float(negative_amount_rate)
INVALID_STATUS_RATE = float(invalid_status_rate)

TIER_MAP = {"xs": 1_000, "s": 10_000, "m": 100_000, "l": 1_000_000}
N_PARTIES = TIER_MAP.get(scale_tier, 10_000)
N_ACCOUNTS = int(N_PARTIES * 1.5)
N_TXN_PER_DAY = N_PARTIES * 3  # 3 txns per party per day for the 's' tier

DATE_RANGE = [(START + dt.timedelta(days=i)) for i in range((END - START).days + 1)]
N_DAYS = len(DATE_RANGE)

MAX_DAY_TXN = max(1, math.ceil(N_TXN_PER_DAY * 1.2))

PARTY_BASE = 100_000_000
ACCOUNT_BASE = 200_000_000
TRANSACTION_BASE = 300_000_000

TRANSACTION_TYPES = ["credit", "debit", "transfer", "fee"]
STATUSES = ["posted", "pending", "failed", "reversed"]
CURRENCIES = ["USD", "EUR", "GBP", "JPY", "SGD"]


def weighted_status_expr(u_col, weights):
    expr = F.lit(weights[-1][0])
    cum = 0.0
    for status, w in weights:
        cum += w
        expr = F.when(u_col < cum, F.lit(status)).otherwise(expr)
    return expr


STATUS_WEIGHTS = [("posted", 0.70), ("pending", 0.15), ("failed", 0.10), ("reversed", 0.05)]

def build_transactions_for_day(d: dt.date, day_index: int):
    day_seed = SEED + day_index
    day_offset = day_index * MAX_DAY_TXN
    n_day = N_TXN_PER_DAY
    # Slight weekday boost for business days
    if d.weekday() in (1, 2, 3, 4):
        n_day = int(n_day * 1.2)

    partitions = max(1, min(200, math.ceil(n_day / 50_000)))

    txns = (
        spark.range(0, n_day, step=1, numPartitions=partitions)
             .withColumnRenamed("id", "seq")
             .withColumn("transaction_id", (F.col("seq") + F.lit(TRANSACTION_BASE + day_offset)).cast("string"))
    )

    # Account assignment
    txns = (
        txns
        .withColumn("account_idx", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(SEED + 1)), F.lit(N_ACCOUNTS)))
        .withColumn("account_id", (F.col("account_idx") + F.lit(ACCOUNT_BASE)).cast("string"))
    )

    # Type, currency, amount, timestamp
    txns = (
        txns
        .withColumn("h_type", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 2)), F.lit(len(TRANSACTION_TYPES))).cast("int"))
        .withColumn("transaction_type", F.element_at(F.array(*[F.lit(t) for t in TRANSACTION_TYPES]), F.col("h_type") + 1))
        .withColumn("h_cur", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 3)), F.lit(len(CURRENCIES))).cast("int"))
        .withColumn("currency_code", F.element_at(F.array(*[F.lit(c) for c in CURRENCIES]), F.col("h_cur") + 1))
        .withColumn("amount_base", F.round(F.lit(10.0) + F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 4)), F.lit(50_000)) / F.lit(100.0), 2))
        .withColumn("amount", F.col("amount_base").cast("string"))
        .withColumn("h", F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 5)))
        .withColumn("hour",   F.lit(8) + F.pmod(F.col("h"), F.lit(10)).cast("int"))
        .withColumn("minute", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 6)), F.lit(60)).cast("int"))
        .withColumn("second", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 7)), F.lit(60)).cast("int"))
        .withColumn("transaction_ts",
                    F.to_timestamp(
                        F.concat(F.lit(str(d)), F.lit(" "),
                                 F.lpad(F.col("hour").cast("string"), 2, "0"), F.lit(":"),
                                 F.lpad(F.col("minute").cast("string"), 2, "0"), F.lit(":"),
                                 F.lpad(F.col("second").cast("string"), 2, "0")),
                        "yyyy-MM-dd HH:mm:ss"))
        .withColumn("u_status", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 8)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("status", weighted_status_expr(F.col("u_status"), STATUS_WEIGHTS))
        .drop("h", "hour", "minute", "second", "h_type", "h_cur", "amount_base", "account_idx", "u_status")
    )

    # Realistic defects
    txns = (
        txns
        .withColumn("u_null", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 10)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("amount", F.when(F.col("u_null") < NULL_RATE, F.lit(None)).otherwise(F.col("amount")))
        .withColumn("u_neg", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 11)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("amount", F.when(F.col("u_neg") < NEGATIVE_AMOUNT_RATE,
                                     F.concat(F.lit("-"), F.col("amount")))
                               .otherwise(F.col("amount")))
        .withColumn("u_orphan", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 12)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("account_id", F.when(F.col("u_orphan") < ORPHAN_FK_RATE,
                                          (F.col("account_id").cast("bigint") + F.lit(900_000_000)).cast("string"))
                                   .otherwise(F.col("account_id")))
        .withColumn("u_status_bad", F.pmod(F.xxhash64(F.col("transaction_id"), F.lit(day_seed + 13)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("status", F.when(F.col("u_status_bad") < INVALID_STATUS_RATE, F.lit("UNKNOWN"))
                               .otherwise(F.col("status")))
        .drop("u_null", "u_neg", "u_orphan", "u_status_bad")
    )

    # Cast everything to strings to simulate raw JSON
    raw = (
        txns
        .select("account_id", "transaction_id", "transaction_type", "amount",
                "currency_code", "transaction_ts", "status")
    )

    if DUPLICATE_RATE > 0:
        dup_sample = raw.sample(False, DUPLICATE_RATE, seed=day_seed + 20)
        raw = raw.unionByName(dup_sample)

    return raw


started_at = dt.datetime.utcnow()

total_rows = 0
files_per_day = []

for d in DATE_RANGE:
    day_index = (d - BASE).days
    raw = build_transactions_for_day(d, day_index)
    day_path = f"{TARGET_PATH}/ingest_date={d}"
    (raw.write.format("json")
        .mode("overwrite")
        .option("compression", "gzip")
        .save(day_path))
    day_count = raw.count()
    total_rows += day_count
    files_per_day.append((str(d), day_count))
    print(f"Wrote {day_count:,} raw transactions for {d} to {day_path}")


manifest = {
    "generator_version": "1.0.0",
    "generated_at_utc": dt.datetime.utcnow().isoformat() + "Z",
    "runtime": {"synapse_spark": "3.4", "spark": "3.4.1", "delta": "2.4.0", "python": "3.10"},
    "seed": SEED,
    "scale_tier": scale_tier,
    "n_txn_per_day": N_TXN_PER_DAY,
    "date_range": [str(START), str(END)],
    "defect_rates": {
        "null_amount": NULL_RATE,
        "duplicate": DUPLICATE_RATE,
        "orphan_fk": ORPHAN_FK_RATE,
        "negative_amount": NEGATIVE_AMOUNT_RATE,
        "invalid_status": INVALID_STATUS_RATE
    },
    "files_per_day": files_per_day
}

mssparkutils.fs.put(f"{LAKE}/_control/manifest/{RUN_ID}_gen_fact_account_transaction.json",
                    json.dumps(manifest, indent=2), overwrite=True)

# -------------------------------------------------------------------------
# Audit + exit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      "fin_bronze/account_transaction/_raw", None, 0, total_rows, 0, "SUCCEEDED", "", started_at, ended_at,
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
    "n_days": N_DAYS
}))
