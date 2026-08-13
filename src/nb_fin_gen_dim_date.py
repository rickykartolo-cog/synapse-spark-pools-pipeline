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
start_date = "2023-01-01"
end_date = "2027-12-31"

# %%
# -------------------------------------------------------------------------
# nb_fin_gen_dim_date
# Generate the financial date dimension (fin_gold.dim_date).
# Full overwrite; safe to rebuild.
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
NOTEBOOK = ctx.get("notebookname", "nb_fin_gen_dim_date")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_TABLE = "fin_gold.dim_date"

started_at = dt.datetime.utcnow()

START = dt.date.fromisoformat(start_date)
END = dt.date.fromisoformat(end_date)

HOLIDAYS = [
    "2023-01-01", "2023-07-04", "2023-12-25",
    "2024-01-01", "2024-07-04", "2024-12-25",
    "2025-01-01", "2025-07-04", "2025-12-25",
    "2026-01-01", "2026-07-04", "2026-12-25",
    "2027-01-01", "2027-07-04", "2027-12-25"
]

dim_date = (
    spark.sql(f"SELECT explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) AS date")
         .withColumn("date_key",      F.date_format("date", "yyyyMMdd").cast("int"))
         .withColumn("year",          F.year("date"))
         .withColumn("quarter",       F.quarter("date"))
         .withColumn("month",         F.month("date"))
         .withColumn("day",           F.dayofmonth("date"))
         .withColumn("day_of_week",   F.dayofweek("date"))
         .withColumn("day_name",      F.date_format("date", "EEEE"))
         .withColumn("month_name",    F.date_format("date", "MMMM"))
         .withColumn("is_weekend",    F.dayofweek("date").isin(1, 7))
         .withColumn("is_holiday",    F.col("date").isin(*HOLIDAYS))
         .withColumn("fiscal_year",
                     F.when(F.month("date") >= 10, F.year("date") + 1).otherwise(F.year("date")))
         .withColumn("_ingest_ts",    F.current_timestamp())
         .withColumn("_run_id",       F.lit(RUN_ID))
)

(dim_date.write.format("delta").mode("overwrite")
   .option("overwriteSchema", "false")
   .saveAsTable(TARGET_TABLE))

rows_written = dim_date.count()

# -------------------------------------------------------------------------
# DQ gate
# -------------------------------------------------------------------------
pk_not_null = dim_date.where("date_key IS NOT NULL").count() == rows_written
pk_unique = dim_date.select("date_key").distinct().count() == rows_written
no_gaps = rows_written == (END - START).days + 1

dq_rows = [
    (RUN_ID, TARGET_TABLE, "pk_not_null",  "fail", 0 if pk_not_null else 1, pk_not_null,  dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "pk_unique",    "fail", 0 if pk_unique else 1,   pk_unique,    dt.datetime.utcnow()),
    (RUN_ID, TARGET_TABLE, "date_range",   "fail", 0 if no_gaps else 1,      no_gaps,      dt.datetime.utcnow())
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
