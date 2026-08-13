# Generation Manifest

## Overview

Artifact set generated for a realistic mock enterprise sales data warehouse on **Azure Synapse Spark 3.4 / Delta Lake 2.4**.

## Generation parameters

| Parameter | Value |
|---|---|
| Generator version | 1.0.0 |
| Default seed | 20260812 |
| Default scale tier | `s` |
| Default synthetic timeline base date | 2026-08-01 |
| Default date range (seed) | 2026-08-01 to 2026-08-07 (dev) / 2026-08-30 (prod pipeline default) |
| Default storage account placeholder | `adlsdev01` |

## Runtime

| Component | Version |
|---|---|
| Synapse Spark runtime | 3.4 |
| Apache Spark | 3.4.1 |
| Delta Lake | 2.4.0 |
| Python | 3.10 |

## Entities

### Sales domain

| Table | Zone | Format | Partitioned by | Key/surrogate key |
|---|---|---|---|---|
| `control.ctl_watermark` | control | Delta | — | `(pipeline_name, entity_name)` |
| `control.ctl_run_audit` | control | Delta | — | run_id (audit) |
| `control.ctl_dq_results` | control | Delta | — | run_id (audit) |
| `sales_bronze.br_orders` | bronze | Delta | `ingest_date` | order_id (source) |
| `sales_bronze.br_inventory` | bronze | Delta | `ingest_date` | (store_id, product_id, inventory_date) |
| `sales_silver.sl_orders` | silver | Delta | — | order_id |
| `sales_silver.sl_inventory` | silver | Delta | — | (store_id, product_id, inventory_date) |
| `sales_gold.dim_date` | gold | Delta | — | date_key |
| `sales_gold.dim_customer` | gold | Delta | — | customer_sk (SCD2) |
| `sales_gold.dim_product` | gold | Delta | — | product_sk (SCD1) |
| `sales_gold.dim_store` | gold | Delta | — | store_sk |
| `sales_gold.fact_orders` | gold | Delta | — | order_id |
| `sales_gold.fact_inventory` | gold | Delta | — | (date_key, product_sk, store_sk) |

### Financial domain (`fin_*`)

| Table | Zone | Format | Partitioned by | Key/surrogate key |
|---|---|---|---|---|
| `fin_bronze.br_party` | bronze | Delta | `ingest_date` | party_id |
| `fin_bronze.br_party_account` | bronze | Delta | `ingest_date` | account_id |
| `fin_bronze.br_party_kyc_record` | bronze | Delta | `ingest_date` | (party_id, kyc_type_code, checked_date) |
| `fin_bronze.br_account_transaction` | bronze | Delta | `ingest_date` | transaction_id |
| `fin_silver.sl_party` | silver | Delta | — | party_id |
| `fin_silver.sl_party_account` | silver | Delta | — | account_id |
| `fin_silver.sl_party_kyc_record` | silver | Delta | — | (party_id, kyc_type_code, checked_date) |
| `fin_silver.sl_account_transaction` | silver | Delta | — | transaction_id |
| `fin_gold.dim_party` | gold | Delta | — | party_sk (SCD2) |
| `fin_gold.dim_account` | gold | Delta | — | account_sk (SCD2) |
| `fin_gold.dim_kyc_type` | gold | Delta | — | kyc_type_sk (SCD1) |
| `fin_gold.dim_date` | gold | Delta | — | date_key |
| `fin_gold.fact_account_transaction` | gold | Delta | — | transaction_id |
| `fin_gold.fact_kyc_status` | gold | Delta | — | (date_key, party_sk, kyc_type_sk) |
| `fin_gold.fact_balance_snapshot` | gold | Delta | — | (date_key, account_sk) |

## Key spaces

### Sales

| Entity | Base | Range end |
|---|---|---|
| `customer_id` | 100,000,000 | 199,999,999 |
| `product_id` | 200,000,000 | 299,999,999 |
| `order_id` | 300,000,000 | 399,999,999 |
| `store_id` | 400,000,000 | 409,999,999 |

### Financial

| Entity | Base | Range end |
|---|---|---|
| `party_id` | 100,000,000 | 199,999,999 |
| `account_id` | 200,000,000 | 299,999,999 |
| `transaction_id` | 300,000,000 | 399,999,999 |

## Defect rates (bronze orders)

| Defect | Rate | Downstream handling |
|---|---|---|
| Null optional (`unit_price`, `discount_pct`) | 3% | Coalesced from `dim_product` or default to 0 in silver; recomputed `order_amount` |
| Duplicate rows | 0.5% | Deduplicated by `order_id` with `row_number()` over `_ingest_ts` in silver |
| Orphan `customer_id` | 0.2% | Passed through to gold; resolved to `-1` unknown member |
| Out-of-range `order_amount` | 0.1% | Quarantined in silver |
| Malformed `status` whitespace | 1% | Trimmed/upper-cased in silver |
| Incremental updates | 5% | Re-emitted order events; silver keeps latest; gold MERGEs on `order_id` |

## Determinism

- Keys derived from `spark.range`.
- Attribute values derived from `F.xxhash64(key, seed)` and `F.pmod`.
- `F.rand(seed)` is not used for keys or business values; only reserved for future noise columns.

## Deviations from the design guide

- Added `dim_store` and `fact_inventory` to the standard mock schema to demonstrate periodic snapshots and multi-fact warehouses.
- Added `nb_gold_apply_customer_updates` to demonstrate SCD2 incremental changes.
- Added a `base_date` parameter to `nb_gen_fact_orders` so daily incremental runs advance order id spaces instead of reusing day-0 ids.
- Added serverless SQL views in `/sqlscript/` even though they are optional per §13.
- `fact_orders` and `fact_inventory` are intentionally **not** partitioned because the default `s` tier is well under the ~1 GB partition threshold; `replaceWhere` on `date_key` still provides idempotency.
- Added a financial/banking domain (`fin_*`) with `party`, `account`, `kyc`, and `transaction` entities side-by-side with the sales domain.
- Added an offline `pytest` validation harness under `/tests/` covering static checks, unit tests, and optional Spark dry-runs.
- Added shared `src/common/` helper modules to keep notebook logic DRY and testable.

## File inventory

```
/notebook/*.json             37 Synapse notebook artifacts (sales + financial)
/pipeline/*.json             4 Synapse pipeline artifacts
/sqlscript/*.sql             2 serverless SQL scripts
/ddl/*.sql                   8 DDL scripts
/config/*.json               2 parameter files
/config/requirements.txt     Pool-level requirements
/config/requirements-dev.txt Local validation requirements
/src/*.py                    37 editable notebook sources (sales + financial)
/src/common/*.py             Shared helper modules for notebooks and tests
/tests/*.py                  pytest validation harness
/build_notebooks.py          Notebook generator
/build_pipelines.py          Pipeline generator
/README.md                   Deployment and runtime guide
MANIFEST.md                  This file
```
