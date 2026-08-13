-- Azure Synapse Spark 3.4 / Delta Lake 2.4
-- Gold tables: business-ready dimensional model.
-- Replace <storage_account> with the target ADLS Gen2 account before deployment.

-- -------------------------------------------------
-- Date dimension (fully deterministic, rebuilt rarely)
-- -------------------------------------------------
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
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 60 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);

-- -------------------------------------------------
-- Customer dimension (SCD Type 2)
-- -------------------------------------------------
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
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 60 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);

-- -------------------------------------------------
-- Product dimension (SCD Type 1)
-- -------------------------------------------------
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
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 60 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);

-- -------------------------------------------------
-- Store dimension
-- -------------------------------------------------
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
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 60 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);

-- -------------------------------------------------
-- Unknown member rows (dimension defaults)
-- -------------------------------------------------
-- Populated by the dimension-generator notebooks so every LEFT join has a -1 fallback.

-- -------------------------------------------------
-- Order transaction fact
-- -------------------------------------------------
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
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 60 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);

-- -------------------------------------------------
-- Inventory periodic snapshot fact
-- -------------------------------------------------
CREATE TABLE IF NOT EXISTS sales_gold.fact_inventory (
    date_key      INT     NOT NULL,
    product_sk    BIGINT  NOT NULL,
    store_sk      BIGINT  NOT NULL,
    on_hand_qty   INT,
    _ingest_ts    TIMESTAMP,
    _run_id       STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/gold/facts/fact_inventory'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.logRetentionDuration'       = 'interval 60 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);
