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
# nb_fin_gold_build_fact_account_transaction
# Silver transactions + dimensions -> fin_gold.fact_account_transaction.
# Idempotency: replaceWhere on the processed date_key range.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_gold_build_fact_account_transaction")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "fin_gold.fact_account_transaction"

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

# Resolve the current party_sk for every current account.
account = (spark.table("fin_gold.dim_account")
                .where("_is_current = true")
                .select("account_id", "account_sk", "party_id")
                .join(party, "party_id", "left")
                .select("account_id", "account_sk",
                        F.coalesce(F.col("party_sk"), F.lit(-1)).alias("party_sk")))

# -------------------------------------------------------------------------
# Read silver for the date window
# -------------------------------------------------------------------------
silver = (spark.read.format("delta").load(f"{LAKE}/fin_silver/account_transaction")
                .where((F.to_date("transaction_ts") >= F.lit(START)) &
                       (F.to_date("transaction_ts") <= F.lit(END))))

rows_read = silver.count()

# -------------------------------------------------------------------------
# Join to dimensions and project
# -------------------------------------------------------------------------
gold = (silver.alias("t")
    .join(account.alias("a"), "account_id", "left")
    .select(
        F.date_format("t.transaction_ts", "yyyyMMdd").cast("int").alias("date_key"),
        F.coalesce(F.col("a.party_sk"),   F.lit(-1)).alias("party_sk"),
        F.coalesce(F.col("a.account_sk"), F.lit(-1)).alias("account_sk"),
        F.col("t.transaction_id"),
        F.col("t.transaction_type"),
        F.col("t.amount"),
        F.col("t.currency_code"),
        F.col("t.transaction_ts"),
        F.col("t.status"),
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
distinct = target.select("transaction_id").distinct().count()
pk_unique = total == distinct
pk_not_null = target.where("transaction_id IS NOT NULL").count() == total
amount_ok = target.where("amount IS NULL OR amount < 0").count() == 0
unknown_party   = target.where("party_sk = -1").count()
unknown_account = target.where("account_sk = -1").count()

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",       "fail", 0 if pk_not_null else 1, pk_not_null, dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",         "fail", 0 if pk_unique else 1,   pk_unique,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "amount_non_negative", "fail", 0 if amount_ok else 1,  amount_ok,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "unknown_party",     "warn", unknown_party,   unknown_party == 0,   dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "unknown_account",   "warn", unknown_account, unknown_account == 0, dt.datetime.utcnow())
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
