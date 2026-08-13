# folder: monitoring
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
load_date = "2026-08-01"

# %%
# -------------------------------------------------------------------------
# nb_dq_report
# Summarize the most recent DQ results and table row counts for a load_date.
# Returns a JSON report; does not write data.
# -------------------------------------------------------------------------
import json
import datetime as dt
from pyspark.sql import functions as F
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_dq_report")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"

LOAD_DATE = dt.date.fromisoformat(load_date)

# -------------------------------------------------------------------------
# Latest DQ results per table/rule
# -------------------------------------------------------------------------
dq = (spark.read.format("delta").load(f"{LAKE}/_control/dq_results")
           .where(F.col("run_id") == F.lit(RUN_ID)))

dq_summary = (dq
    .groupBy("table_name", "rule", "severity")
    .agg(F.max("checked_at").alias("latest_checked"),
         F.first("passed").alias("passed"),
         F.first("bad_rows").alias("bad_rows"))
    .collect())

# -------------------------------------------------------------------------
# Row counts for core tables
# -------------------------------------------------------------------------
tables = [
    "sales_bronze.br_orders",
    "sales_bronze.br_inventory",
    "sales_silver.sl_orders",
    "sales_silver.sl_inventory",
    "sales_gold.dim_customer",
    "sales_gold.dim_product",
    "sales_gold.dim_store",
    "sales_gold.dim_date",
    "sales_gold.fact_orders",
    "sales_gold.fact_inventory"
]

counts = {}
for t in tables:
    try:
        counts[t] = spark.table(t).count()
    except Exception:
        counts[t] = None

# -------------------------------------------------------------------------
# Compose report
# -------------------------------------------------------------------------
report = {
    "run_id": RUN_ID,
    "load_date": str(LOAD_DATE),
    "generated_at_utc": dt.datetime.utcnow().isoformat() + "Z",
    "dq_summary": [
        {"table": r.table_name, "rule": r.rule, "severity": r.severity,
         "passed": bool(r.passed), "bad_rows": r.bad_rows, "latest_checked": str(r.latest_checked)}
        for r in dq_summary
    ],
    "row_counts": counts,
    "notebook": NOTEBOOK,
    "pool": POOL
}

# -------------------------------------------------------------------------
# Exit
# -------------------------------------------------------------------------
mssparkutils.notebook.exit(json.dumps(report, indent=2, default=str))
