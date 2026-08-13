-- Azure Synapse Spark 3.4 / Delta Lake 2.4
-- Bronze tables: raw, source-shaped, append-only with run_id.
-- Replace <storage_account> with the target ADLS Gen2 account before deployment.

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
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);

CREATE TABLE IF NOT EXISTS sales_bronze.br_inventory (
    store_id      STRING,
    product_id    STRING,
    inventory_date STRING,
    on_hand_qty   STRING,
    ingest_date   DATE,
    _ingest_ts    TIMESTAMP,
    _source_file  STRING,
    _run_id       STRING,
    _batch_id     STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/bronze/erp/br_inventory'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);
