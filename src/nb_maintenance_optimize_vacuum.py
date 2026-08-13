# folder: maintenance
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
days_back = "7"

# %%
# -------------------------------------------------------------------------
# nb_maintenance_optimize_vacuum
# Weekly maintenance: OPTIMIZE recent partitions and VACUUM with 7-day retention.
# Idempotency: OPTIMIZE and VACUUM are safe to repeat.
# -------------------------------------------------------------------------
import json
import datetime as dt
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_maintenance_optimize_vacuum")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"

DAYS_BACK = int(days_back)
started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Tables to maintain (zone, table_name, partition_predicate)
# -------------------------------------------------------------------------
tables = [
    ("sales_bronze.br_orders",     f"ingest_date >= current_date() - INTERVAL {DAYS_BACK} DAYS"),
    ("sales_bronze.br_inventory",  f"ingest_date >= current_date() - INTERVAL {DAYS_BACK} DAYS"),
    ("sales_silver.sl_orders",     f"order_date >= current_date() - INTERVAL {DAYS_BACK} DAYS"),
    ("sales_silver.sl_inventory",  f"inventory_date >= current_date() - INTERVAL {DAYS_BACK} DAYS"),
    ("sales_gold.fact_orders",     f"date_key >= int(date_format(current_date() - INTERVAL {DAYS_BACK} DAYS, 'yyyyMMdd'))"),
    ("sales_gold.fact_inventory",  f"date_key >= int(date_format(current_date() - INTERVAL {DAYS_BACK} DAYS, 'yyyyMMdd'))")
]

results = []
for table, predicate in tables:
    try:
        spark.sql(f"OPTIMIZE {table} WHERE {predicate}")
        spark.sql(f"VACUUM {table} RETAIN 168 HOURS")
        results.append({"table": table, "status": "ok"})
    except Exception as e:
        results.append({"table": table, "status": "error", "message": str(e)})

# -------------------------------------------------------------------------
# Audit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
rows_written = len(results)
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      "maintenance", None, 0, rows_written, 0, "SUCCEEDED", "", started_at, ended_at,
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
    "results": results
}))
