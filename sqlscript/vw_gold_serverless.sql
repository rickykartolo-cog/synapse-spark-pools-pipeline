-- Serverless SQL pool views over the Spark-managed gold Delta tables.
-- Synapse shares Spark databases/tables with the serverless SQL pool asynchronously.
-- Query in lower case per the shared metadata contract.

CREATE OR ALTER VIEW sales_gold.vw_dim_customer_current
AS
SELECT customer_sk, customer_id, name, email, segment, country_code, signup_date,
       _valid_from, _valid_to, _is_current
FROM sales_gold.dim_customer
WHERE _is_current = true;

CREATE OR ALTER VIEW sales_gold.vw_fact_orders_daily
AS
SELECT fo.order_id, fo.customer_sk, fo.product_sk, fo.store_sk, fo.date_key,
       fo.order_ts, fo.quantity, fo.unit_price, fo.discount_pct, fo.order_amount, fo.status,
       dd.date, dc.segment AS customer_segment, dp.category AS product_category,
       ds.region AS store_region
FROM sales_gold.fact_orders fo
LEFT JOIN sales_gold.dim_date dd ON fo.date_key = dd.date_key
LEFT JOIN sales_gold.dim_customer dc ON fo.customer_sk = dc.customer_sk AND dc._is_current = true
LEFT JOIN sales_gold.dim_product dp ON fo.product_sk = dp.product_sk
LEFT JOIN sales_gold.dim_store ds ON fo.store_sk = ds.store_sk;

CREATE OR ALTER VIEW sales_gold.vw_fact_inventory_daily
AS
SELECT fi.date_key, fi.product_sk, fi.store_sk, fi.on_hand_qty,
       dp.sku, dp.category, dp.subcategory, ds.store_name, ds.region
FROM sales_gold.fact_inventory fi
LEFT JOIN sales_gold.dim_product dp ON fi.product_sk = dp.product_sk
LEFT JOIN sales_gold.dim_store ds ON fi.store_sk = ds.store_sk;
