-- Azure Synapse Spark 3.4 / Delta Lake 2.4
-- Control tables: watermark, run audit, dq results.
-- Replace <storage_account> with the target ADLS Gen2 account before deployment.

CREATE TABLE IF NOT EXISTS control.ctl_watermark (
    pipeline_name  STRING  NOT NULL,
    entity_name    STRING  NOT NULL,
    watermark_ts   TIMESTAMP,
    watermark_val  STRING,
    updated_at     TIMESTAMP,
    updated_by_run STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/_control/watermark';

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
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/_control/run_audit';

CREATE TABLE IF NOT EXISTS control.ctl_dq_results (
    run_id      STRING,
    table_name  STRING,
    rule        STRING,
    severity    STRING,
    bad_rows    BIGINT,
    passed      BOOLEAN,
    checked_at  TIMESTAMP
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/_control/dq_results';
