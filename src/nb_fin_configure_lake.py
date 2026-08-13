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
# nb_fin_configure_lake
# Bootstrap financial-domain databases and Delta tables.
# Safe to re-run (CREATE IF NOT EXISTS).  Control tables are shared.
# -------------------------------------------------------------------------
import json
import datetime as dt
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_fin_configure_lake")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"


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
spark.sql(f"CREATE DATABASE IF NOT EXISTS fin_bronze LOCATION '{LAKE}/fin_bronze'")
spark.sql(f"CREATE DATABASE IF NOT EXISTS fin_silver LOCATION '{LAKE}/fin_silver'")
spark.sql(f"CREATE DATABASE IF NOT EXISTS fin_gold   LOCATION '{LAKE}/fin_gold'")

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
exec_ddl("fin_bronze.br_party", """
CREATE TABLE IF NOT EXISTS fin_bronze.br_party (
    party_id            STRING  NOT NULL,
    source_system       STRING,
    raw_name            STRING,
    raw_email           STRING,
    raw_phone           STRING,
    raw_address_json    STRING,
    raw_date_of_birth   STRING,
    raw_country_code    STRING,
    raw_segment         STRING,
    ingest_date         DATE    NOT NULL,
    _ingest_ts          TIMESTAMP,
    _run_id             STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_bronze/party'
""")

exec_ddl("fin_bronze.br_party_account", """
CREATE TABLE IF NOT EXISTS fin_bronze.br_party_account (
    party_id        STRING  NOT NULL,
    account_id      STRING  NOT NULL,
    account_type    STRING,
    currency_code   STRING,
    status          STRING,
    open_date       STRING,
    ingest_date     DATE    NOT NULL,
    _ingest_ts      TIMESTAMP,
    _run_id         STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_bronze/party_account'
""")

exec_ddl("fin_bronze.br_party_kyc_record", """
CREATE TABLE IF NOT EXISTS fin_bronze.br_party_kyc_record (
    party_id        STRING  NOT NULL,
    kyc_type_code   STRING  NOT NULL,
    status          STRING,
    checked_date    STRING,
    ingest_date     DATE    NOT NULL,
    _ingest_ts      TIMESTAMP,
    _run_id         STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_bronze/party_kyc_record'
""")

exec_ddl("fin_bronze.br_account_transaction", """
CREATE TABLE IF NOT EXISTS fin_bronze.br_account_transaction (
    account_id        STRING  NOT NULL,
    transaction_id    STRING  NOT NULL,
    transaction_type  STRING,
    amount            STRING,
    currency_code     STRING,
    transaction_ts    STRING,
    status            STRING,
    ingest_date       DATE    NOT NULL,
    _ingest_ts        TIMESTAMP,
    _run_id           STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_bronze/account_transaction'
""")

# -------------------------------------------------------------------------
# Silver tables
# -------------------------------------------------------------------------
exec_ddl("fin_silver.sl_party", """
CREATE TABLE IF NOT EXISTS fin_silver.sl_party (
    party_id        STRING      NOT NULL,
    name            STRING,
    email           STRING,
    phone           STRING,
    date_of_birth   DATE,
    country_code    STRING,
    segment         STRING,
    _hash_diff      STRING      NOT NULL,
    _ingest_ts      TIMESTAMP,
    _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_silver/party'
""")

exec_ddl("fin_silver.sl_party_account", """
CREATE TABLE IF NOT EXISTS fin_silver.sl_party_account (
    party_id        STRING      NOT NULL,
    account_id      STRING      NOT NULL,
    account_type    STRING,
    currency_code   STRING,
    status          STRING,
    open_date       DATE,
    _hash_diff      STRING      NOT NULL,
    _ingest_ts      TIMESTAMP,
    _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_silver/party_account'
""")

exec_ddl("fin_silver.sl_party_kyc_record", """
CREATE TABLE IF NOT EXISTS fin_silver.sl_party_kyc_record (
    party_id        STRING      NOT NULL,
    kyc_type_code   STRING      NOT NULL,
    status          STRING,
    checked_date    DATE,
    _hash_diff      STRING      NOT NULL,
    _ingest_ts      TIMESTAMP,
    _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_silver/party_kyc_record'
""")

exec_ddl("fin_silver.sl_account_transaction", """
CREATE TABLE IF NOT EXISTS fin_silver.sl_account_transaction (
    account_id        STRING        NOT NULL,
    transaction_id    STRING        NOT NULL,
    transaction_type  STRING,
    amount            DECIMAL(18,2),
    currency_code     STRING,
    transaction_ts    TIMESTAMP,
    status            STRING,
    _hash_diff        STRING        NOT NULL,
    _ingest_ts        TIMESTAMP,
    _run_id           STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_silver/account_transaction'
""")

# -------------------------------------------------------------------------
# Gold tables
# -------------------------------------------------------------------------
exec_ddl("fin_gold.dim_party", """
CREATE TABLE IF NOT EXISTS fin_gold.dim_party (
    party_sk        BIGINT      NOT NULL,
    party_id        STRING      NOT NULL,
    name            STRING,
    email           STRING,
    phone           STRING,
    date_of_birth   DATE,
    country_code    STRING,
    segment         STRING,
    _valid_from     DATE        NOT NULL,
    _valid_to       DATE        NOT NULL,
    _is_current     BOOLEAN     NOT NULL,
    _hash_diff      STRING      NOT NULL,
    _ingest_ts      TIMESTAMP,
    _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/dimensions/dim_party'
""")

exec_ddl("fin_gold.dim_account", """
CREATE TABLE IF NOT EXISTS fin_gold.dim_account (
    account_sk      BIGINT      NOT NULL,
    account_id      STRING      NOT NULL,
    party_id        STRING      NOT NULL,
    party_sk        BIGINT,
    account_type    STRING,
    currency_code   STRING,
    status          STRING,
    open_date       DATE,
    _valid_from     DATE        NOT NULL,
    _valid_to       DATE        NOT NULL,
    _is_current     BOOLEAN     NOT NULL,
    _hash_diff      STRING      NOT NULL,
    _ingest_ts      TIMESTAMP,
    _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/dimensions/dim_account'
""")

exec_ddl("fin_gold.dim_kyc_type", """
CREATE TABLE IF NOT EXISTS fin_gold.dim_kyc_type (
    kyc_type_sk     BIGINT      NOT NULL,
    kyc_type_code   STRING      NOT NULL,
    kyc_type_name   STRING,
    description     STRING,
    _ingest_ts      TIMESTAMP,
    _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/dimensions/dim_kyc_type'
""")

exec_ddl("fin_gold.dim_date", """
CREATE TABLE IF NOT EXISTS fin_gold.dim_date (
    date_key          INT         NOT NULL,
    date              DATE        NOT NULL,
    year              INT,
    quarter           INT,
    month             INT,
    day               INT,
    day_of_week       INT,
    day_name          STRING,
    month_name        STRING,
    is_weekend        BOOLEAN,
    is_holiday        BOOLEAN,
    fiscal_year       INT,
    _ingest_ts        TIMESTAMP,
    _run_id           STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/dimensions/dim_date'
""")

exec_ddl("fin_gold.fact_account_transaction", """
CREATE TABLE IF NOT EXISTS fin_gold.fact_account_transaction (
    date_key          INT           NOT NULL,
    party_sk          BIGINT,
    account_sk        BIGINT,
    transaction_id    STRING        NOT NULL,
    transaction_type  STRING,
    amount            DECIMAL(18,2),
    currency_code     STRING,
    transaction_ts    TIMESTAMP,
    status            STRING,
    _ingest_ts        TIMESTAMP,
    _run_id           STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/facts/fact_account_transaction'
""")

exec_ddl("fin_gold.fact_kyc_status", """
CREATE TABLE IF NOT EXISTS fin_gold.fact_kyc_status (
    date_key          INT       NOT NULL,
    party_sk          BIGINT,
    kyc_type_sk       BIGINT,
    status            STRING,
    checked_date      DATE,
    _ingest_ts        TIMESTAMP,
    _run_id           STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/facts/fact_kyc_status'
""")

exec_ddl("fin_gold.fact_balance_snapshot", """
CREATE TABLE IF NOT EXISTS fin_gold.fact_balance_snapshot (
    date_key        INT       NOT NULL,
    party_sk        BIGINT,
    account_sk      BIGINT,
    balance_amount  DECIMAL(18,2),
    currency_code   STRING,
    _ingest_ts      TIMESTAMP,
    _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/facts/fact_balance_snapshot'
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
      "all_fin_control_bronze_silver_gold_tables", None, rows_read, rows_written, rows_quarantined,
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
    "target": "fin_control_bronze_silver_gold tables",
    "storage_account": storage_account
}))
