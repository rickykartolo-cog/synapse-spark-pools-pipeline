# folder: setup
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

# %%
# -------------------------------------------------------------------------
# nb_configure_lake
# One-time bootstrap: create databases and Delta tables for the mock sales
# warehouse. Safe to re-run (CREATE IF NOT EXISTS).
# -------------------------------------------------------------------------
import json
import datetime as dt
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_configure_lake")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"

# -------------------------------------------------------------------------
# Helper: execute a DDL template and record the audit.
# -------------------------------------------------------------------------
def exec_ddl(name, ddl):
    ddl = ddl.replace("<storage_account>", storage_account)
    # Allow local test runs: if LAKE is a local path, use it for the table location.
    ddl = ddl.replace(f"abfss://lake@{storage_account}.dfs.core.windows.net", LAKE)
    spark.sql(ddl)
    print(f"Ensured table: {name}")

started_at = dt.datetime.utcnow()

# -------------------------------------------------------------------------
# Databases
# -------------------------------------------------------------------------
spark.sql(f"CREATE DATABASE IF NOT EXISTS control LOCATION '{LAKE}/_control'")
spark.sql(f"CREATE DATABASE IF NOT EXISTS sales_bronze LOCATION '{LAKE}/bronze'")
spark.sql(f"CREATE DATABASE IF NOT EXISTS sales_silver LOCATION '{LAKE}/silver'")
spark.sql(f"CREATE DATABASE IF NOT EXISTS sales_gold   LOCATION '{LAKE}/gold'")

# -------------------------------------------------------------------------
# Control tables
# -------------------------------------------------------------------------
exec_ddl("control.ctl_watermark", """
CREATE TABLE IF NOT EXISTS control.ctl_watermark (
    pipeline_name  STRING  NOT NULL,
    entity_name    STRING  NOT NULL,
    watermark_ts   TIMESTAMP,
    watermark_val  STRING,
    updated_at     TIMESTAMP,
    updated_by_run STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/_control/watermark'
""")

exec_ddl("control.ctl_run_audit", """
CREATE TABLE IF NOT EXISTS control.ctl_run_audit (
    run_id           STRING,
    pipeline_job_id  STRING,
    activity_run_id  STRING,
    notebook_name    STRING,
    pool_name        STRING,
    target_table     STRING,
    load_date        DATE,
    rows_read        BIGINT,
    rows_written     BIGINT,
    rows_quarantined BIGINT,
    status           STRING,
    error_message    STRING,
    started_at       TIMESTAMP,
    ended_at         TIMESTAMP,
    duration_sec     DOUBLE
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/_control/run_audit'
""")

exec_ddl("control.ctl_dq_results", """
CREATE TABLE IF NOT EXISTS control.ctl_dq_results (
    run_id      STRING,
    table_name  STRING,
    rule        STRING,
    severity    STRING,
    bad_rows    BIGINT,
    passed      BOOLEAN,
    checked_at  TIMESTAMP
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/_control/dq_results'
""")

# -------------------------------------------------------------------------
# Bronze tables
# -------------------------------------------------------------------------
exec_ddl("sales_bronze.br_orders", """
CREATE TABLE IF NOT EXISTS sales_bronze.br_orders (
    order_id      STRING,
    customer_id   STRING,
    product_id    STRING,
    store_id      STRING,
    order_ts      STRING,
    quantity      STRING,
    unit_price    STRING,
    discount_pct  STRING,
    order_amount  STRING,
    status        STRING,
    ingest_date   DATE,
    _ingest_ts    TIMESTAMP,
    _source_file  STRING,
    _run_id       STRING,
    _batch_id     STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/bronze/erp/br_orders'
""")

exec_ddl("sales_bronze.br_inventory", """
CREATE TABLE IF NOT EXISTS sales_bronze.br_inventory (
    store_id       STRING,
    product_id     STRING,
    inventory_date STRING,
    on_hand_qty    STRING,
    ingest_date    DATE,
    _ingest_ts     TIMESTAMP,
    _source_file   STRING,
    _run_id        STRING,
    _batch_id      STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/bronze/erp/br_inventory'
""")

# -------------------------------------------------------------------------
# Silver tables
# -------------------------------------------------------------------------
exec_ddl("sales_silver.sl_orders", """
CREATE TABLE IF NOT EXISTS sales_silver.sl_orders (
    order_id       BIGINT,
    customer_id    BIGINT,
    product_id     BIGINT,
    store_id       BIGINT,
    order_ts       TIMESTAMP,
    order_date     DATE,
    quantity       INT,
    unit_price     DECIMAL(18,2),
    discount_pct   DOUBLE,
    order_amount   DECIMAL(18,2),
    status         STRING,
    _ingest_ts     TIMESTAMP,
    _source_file   STRING,
    _run_id        STRING,
    _batch_id      STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/silver/sales/sl_orders'
""")

exec_ddl("sales_silver.sl_inventory", """
CREATE TABLE IF NOT EXISTS sales_silver.sl_inventory (
    store_id       BIGINT,
    product_id     BIGINT,
    inventory_date DATE,
    on_hand_qty    INT,
    _ingest_ts     TIMESTAMP,
    _source_file   STRING,
    _run_id        STRING,
    _batch_id      STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/silver/sales/sl_inventory'
""")

# -------------------------------------------------------------------------
# Gold tables
# -------------------------------------------------------------------------
exec_ddl("sales_gold.dim_date", """
CREATE TABLE IF NOT EXISTS sales_gold.dim_date (
    date_key      INT     NOT NULL,
    date          DATE    NOT NULL,
    year          INT,
    quarter       INT,
    month         INT,
    day_of_week   INT,
    is_weekend    BOOLEAN,
    is_holiday    BOOLEAN,
    fiscal_period STRING,
    _ingest_ts    TIMESTAMP,
    _run_id       STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/gold/dimensions/dim_date'
""")

exec_ddl("sales_gold.dim_customer", """
CREATE TABLE IF NOT EXISTS sales_gold.dim_customer (
    customer_sk   BIGINT  NOT NULL,
    customer_id   BIGINT  NOT NULL,
    name          STRING,
    email         STRING,
    segment       STRING,
    country_code  STRING,
    signup_date   DATE,
    _valid_from   DATE,
    _valid_to     DATE,
    _is_current   BOOLEAN,
    _hash_diff    STRING,
    _ingest_ts    TIMESTAMP,
    _run_id       STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/gold/dimensions/dim_customer'
""")

exec_ddl("sales_gold.dim_product", """
CREATE TABLE IF NOT EXISTS sales_gold.dim_product (
    product_sk    BIGINT  NOT NULL,
    product_id    BIGINT  NOT NULL,
    sku           STRING,
    category      STRING,
    subcategory   STRING,
    unit_price    DECIMAL(18,2),
    is_active     BOOLEAN,
    _ingest_ts    TIMESTAMP,
    _run_id       STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/gold/dimensions/dim_product'
""")

exec_ddl("sales_gold.dim_store", """
CREATE TABLE IF NOT EXISTS sales_gold.dim_store (
    store_sk      BIGINT  NOT NULL,
    store_id      BIGINT  NOT NULL,
    store_name    STRING,
    region        STRING,
    country_code  STRING,
    _ingest_ts    TIMESTAMP,
    _run_id       STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/gold/dimensions/dim_store'
""")

exec_ddl("sales_gold.fact_orders", """
CREATE TABLE IF NOT EXISTS sales_gold.fact_orders (
    order_id      BIGINT      NOT NULL,
    customer_sk   BIGINT      NOT NULL,
    product_sk    BIGINT      NOT NULL,
    store_sk      BIGINT      NOT NULL,
    date_key      INT         NOT NULL,
    order_ts      TIMESTAMP,
    quantity      INT,
    unit_price    DECIMAL(18,2),
    discount_pct  DOUBLE,
    order_amount  DECIMAL(18,2),
    status        STRING,
    _ingest_ts    TIMESTAMP,
    _run_id       STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/gold/facts/fact_orders'
""")

exec_ddl("sales_gold.fact_inventory", """
CREATE TABLE IF NOT EXISTS sales_gold.fact_inventory (
    date_key      INT     NOT NULL,
    product_sk    BIGINT  NOT NULL,
    store_sk      BIGINT  NOT NULL,
    on_hand_qty   INT,
    _ingest_ts    TIMESTAMP,
    _run_id       STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/gold/facts/fact_inventory'
""")

# -------------------------------------------------------------------------
# Audit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
rows_written = 0
rows_read = 0
rows_quarantined = 0

(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      "all_control_bronze_silver_gold_tables", None, rows_read, rows_written, rows_quarantined,
      "SUCCEEDED", "", started_at, ended_at, (ended_at - started_at).total_seconds())],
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
    "target": "control/bronze/silver/gold tables",
    "storage_account": storage_account
}))
