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
seed = 20260812

# %%
# -------------------------------------------------------------------------
# nb_fin_gold_build_fact_balance_snapshot
# Derive fin_gold.fact_balance_snapshot from dim_account and the day's
# fact_account_transaction.  Balance = deterministic opening balance +
# signed daily transaction total.
# Idempotency: replaceWhere on the processed date_key range.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F
from notebookutils import mssparkutils

try:
    from common.date_utils import date_key, date_range
except Exception:
    def date_key(d: dt.date) -> int:
        return int(d.strftime("%Y%m%d"))

    def date_range(start: dt.date, end: dt.date):
        if end < start:
            return []
        out = []
        cur = start
        while cur <= end:
            out.append(cur)
            cur += dt.timedelta(days=1)
        return out


ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_gold_build_fact_balance_snapshot")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "fin_gold.fact_balance_snapshot"

SEED = int(seed)
START = dt.date.fromisoformat(start_date)
END   = dt.date.fromisoformat(end_date)
START_KEY = date_key(START)
END_KEY   = date_key(END)

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Dates to materialise
# -------------------------------------------------------------------------
dates = (
    spark.sql(f"SELECT explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) AS snapshot_date")
         .withColumn("date_key", F.date_format("snapshot_date", "yyyyMMdd").cast("int"))
)

# -------------------------------------------------------------------------
# Current accounts (one row per account)
# -------------------------------------------------------------------------
accounts = (spark.table("fin_gold.dim_account")
                 .where("_is_current = true")
                 .select("account_sk", "party_sk", "account_id", "currency_code"))

# -------------------------------------------------------------------------
# Cross join accounts x dates to get one row per account per date,
# then compute a deterministic opening balance.
# -------------------------------------------------------------------------
accounts_with_dates = accounts.crossJoin(dates)
accounts_with_dates = (
    accounts_with_dates
    .withColumn("opening_balance",
                F.round(F.pmod(F.xxhash64(F.col("account_id").cast("bigint"),
                                          F.col("date_key"),
                                          F.lit(SEED)),
                               F.lit(1_000_000)) / F.lit(100.0), 2))
)

# -------------------------------------------------------------------------
# Read transactions for the date window and compute a signed daily total.
# -------------------------------------------------------------------------
txns = (spark.read.format("delta").load(f"{LAKE}/fin_gold/facts/fact_account_transaction")
             .where((F.col("date_key") >= F.lit(START_KEY)) &
                    (F.col("date_key") <= F.lit(END_KEY))))

txns_signed = (
    txns
    .withColumn("signed_amount",
                F.when(F.col("transaction_type") == "credit",  F.col("amount"))
                 .when(F.col("transaction_type") == "debit",   -F.col("amount"))
                 .when(F.col("transaction_type") == "fee",     -F.col("amount"))
                 .otherwise(F.lit(0.0)))
    .groupBy("date_key", "account_sk")
    .agg(F.sum("signed_amount").alias("daily_signed_amount"))
)

# -------------------------------------------------------------------------
# Join and compute closing balance
# -------------------------------------------------------------------------
gold = (accounts_with_dates
    .join(txns_signed, ["date_key", "account_sk"], "left")
    .select(
        F.col("date_key"),
        F.col("party_sk"),
        F.col("account_sk"),
        F.round(F.col("opening_balance") + F.coalesce(F.col("daily_signed_amount"), F.lit(0.0)), 2).alias("balance_amount"),
        F.col("currency_code"),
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
distinct = target.select("date_key", "account_sk").distinct().count()
pk_unique = total == distinct
pk_not_null = target.where("date_key IS NOT NULL AND account_sk IS NOT NULL").count() == total
balance_not_null = target.where("balance_amount IS NULL").count() == 0

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",      "fail", 0 if pk_not_null else 1,      pk_not_null,      dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",        "fail", 0 if pk_unique else 1,        pk_unique,        dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "balance_not_null", "fail", 0 if balance_not_null else 1, balance_not_null, dt.datetime.utcnow())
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
      TARGET_TABLE, START, 0, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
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
