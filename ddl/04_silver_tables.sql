-- Azure Synapse Spark 3.4 / Delta Lake 2.4
-- Silver tables: cleansed, conformed, deduplicated, typed.
-- Replace <storage_account> with the target ADLS Gen2 account before deployment.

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
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);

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
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);
