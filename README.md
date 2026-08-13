# Mock Enterprise Sales Data Warehouse — Azure Synapse Spark 3.4

This repository contains a realistic, demo-ready data warehouse pipeline for **Azure Synapse Analytics Spark pools running Apache Spark 3.4 / Delta Lake 2.4**. It generates synthetic seed and incremental data and flows it through bronze, silver, and gold Delta Lake layers with data quality gates, audit logging, and SCD Type 2 dimensions.

> **Lifecycle warning:** Azure Synapse Runtime for Apache Spark 3.4 reached end of support on **31 March 2026**. New workloads should target Spark 3.5 / Delta 3.2. The artifacts here intentionally stay within the API surface that is common to Delta 2.4 and Delta 3.2 so they can be upgraded by changing the pool/runtime configuration and re-verifying the `%%configure` blocks. See [Forward compatibility](#forward-compatibility) below.

---

## Runtime matrix

| Component | Version |
|---|---|
| Apache Spark | 3.4.1 |
| Delta Lake | 2.4.0 |
| Python | 3.10 |
| Scala | 2.12.17 |
| Java | 11 |
| OS | Mariner 2.0 |

---

## What is delivered

```
/notebook/              Synapse notebook JSON artifacts
/pipeline/              Synapse pipeline JSON artifacts
/sqlscript/             Serverless SQL views over gold
/ddl/                   Canonical CREATE DATABASE/TABLE statements
/config/                Sample parameter files and requirements.txt
/src/                   Editable Python source for notebooks
build_notebooks.py      Generator: src/*.py -> notebook/*.json
build_pipelines.py      Generator: pipeline definitions -> pipeline/*.json
README.md               This file
MANIFEST.md             Generated content inventory
```

### Sales notebooks

| Notebook | Purpose | Idempotency |
|---|---|---|
| `nb_configure_lake` | Create databases, control tables, bronze/silver/gold tables | `CREATE IF NOT EXISTS` |
| `nb_gen_dim_date` | Generate `dim_date` | Full overwrite |
| `nb_gen_dim_customer` | Generate `dim_customer` (SCD2 initial load) | Full overwrite |
| `nb_gen_dim_product` | Generate `dim_product` (SCD1) | Full overwrite |
| `nb_gen_dim_store` | Generate `dim_store` | Full overwrite |
| `nb_gen_fact_orders` | Generate raw order JSON in `bronze/erp/orders/_raw/` | Partition replace by `ingest_date` |
| `nb_gen_fact_inventory` | Generate raw inventory JSON in `bronze/erp/inventory/_raw/` | Partition replace by `ingest_date` |
| `nb_bronze_land_orders` | Load raw orders into `sales_bronze.br_orders` | `replaceWhere` on `ingest_date` |
| `nb_bronze_land_inventory` | Load raw inventory into `sales_bronze.br_inventory` | `replaceWhere` on `ingest_date` |
| `nb_silver_merge_orders` | Cleanse/dedupe orders, MERGE into `sales_silver.sl_orders` | MERGE on `order_id` |
| `nb_silver_merge_inventory` | Cleanse inventory, MERGE into `sales_silver.sl_inventory` | MERGE on natural key |
| `nb_gold_build_fact_orders` | Join silver + dims, build `sales_gold.fact_orders` | `replaceWhere` on `date_key` |
| `nb_gold_build_fact_inventory` | Join silver + dims, build `sales_gold.fact_inventory` | `replaceWhere` on `date_key` |
| `nb_gold_apply_customer_updates` | Generate and apply SCD2 customer changes | Two-step MERGE + append |
| `nb_maintenance_optimize_vacuum` | `OPTIMIZE` + `VACUUM` recent partitions | Safe to repeat |
| `nb_dq_report` | Return latest DQ summary and row counts | Read-only |

### Financial domain notebooks (`fin_*`)

A second, industry-agnostic domain built side-by-side with the sales pipeline:

| Notebook | Purpose |
|---|---|
| `nb_fin_configure_lake` | Create `fin_bronze`, `fin_silver`, `fin_gold` databases and tables |
| `nb_fin_gen_dim_date` | Generate `fin_gold.dim_date` |
| `nb_fin_gen_dim_party` | Generate `fin_gold.dim_party` (SCD2) and raw party JSON |
| `nb_fin_gen_dim_account` | Generate `fin_gold.dim_account` (SCD2) and raw account JSON |
| `nb_fin_gen_dim_kyc_type` | Generate `fin_gold.dim_kyc_type` reference dimension |
| `nb_fin_gen_fact_account_transaction` | Generate raw transaction JSON |
| `nb_fin_gen_fact_kyc_status` | Generate raw KYC record JSON |
| `nb_fin_bronze_land_*` | Land raw JSON into `fin_bronze.*` |
| `nb_fin_silver_merge_*` | Cleanse and MERGE into `fin_silver.*` |
| `nb_fin_gold_build_fact_*` | Build `fin_gold` facts from silver + dimensions |
| `nb_fin_gold_apply_party_updates` | Apply SCD2 party updates |
| `nb_fin_dq_report` | DQ summary for the financial domain |

### Pipelines

| Pipeline | Purpose |
|---|---|
| `pl_seed_mock_warehouse` | One-time bootstrap: create tables, generate dimensions, generate a date range of raw orders/inventory, load bronze → silver → gold, run DQ report. |
| `pl_daily_sales_load` | Daily incremental load for a single `load_date` plus customer SCD2 updates. |
| `pl_fin_seed_mock_warehouse` | One-time bootstrap for the financial domain. |
| `pl_fin_daily_load` | Daily incremental load for financial party/account/KYC/transaction data. |

---

## Deployment steps

1. **Prerequisites**
   - An Azure Synapse workspace with a Spark 3.4 pool named `sparkpool34` (or update `bigDataPool.referenceName` in the notebook JSON and pipeline activities).
   - An ADLS Gen2 account with a container named `lake`.
   - The workspace managed identity and your interactive user have **Storage Blob Data Contributor** on the container.

2. **Replace placeholders**
   - In `/ddl/*.sql`, `/src/*.py`, `/notebook/*.json`, and `/pipeline/*.json`, replace `<storage_account>` / `adlsdev01` with your target storage account. The notebooks also accept `storage_account` as a pipeline parameter.
   - Update `config/parameters.{dev,prod}.json` with your storage account and pool name.

3. **Import artifacts**
   - Import `/notebook/*.json` into your Synapse workspace (Notebooks → Import).
   - Import `/pipeline/*.json` into your Synapse workspace (Integrate → Import).
   - Run the DDL scripts in `/ddl/` (or just run `nb_configure_lake` as the first pipeline activity).

4. **Run the seed pipeline**
   ```text
   pl_seed_mock_warehouse
     env=dev
     storage_account=<your_account>
     start_date=2026-08-01
     end_date=2026-08-07
     base_date=2026-08-01
     scale_tier=s
     seed=20260812
   ```

   `base_date` anchors the synthetic timeline so daily incremental runs do not reuse id spaces.

5. **Run incremental loads**
   ```text
   pl_daily_sales_load
     env=dev
     storage_account=<your_account>
     load_date=2026-08-08
     base_date=2026-08-01
     scale_tier=s
     seed=20260812
   ```

6. **Financial domain**
   - Run `pl_fin_seed_mock_warehouse` to create and populate `fin_bronze` / `fin_silver` / `fin_gold`.
   - Run `/sqlscript/vw_fin_gold_serverless.sql` in the serverless SQL pool for BI views.

---

## Local validation (`tests/`)

A `pytest` harness validates the artifacts without touching Azure Synapse:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r config/requirements-dev.txt
python -m pytest tests/ -q
```

| Test layer | File | Runtime requirements |
|---|---|---|
| Static | `tests/test_static.py` | Python only — checks JSON schema, cell order, forbidden patterns, parameter mapping. |
| Unit | `tests/test_unit.py` | Python + `pyspark` for Spark DataFrame tests. Pure helper tests run without Spark. |
| Dry-run | `tests/test_dry_run.py` | Local Spark 3.4 + Delta 2.4. Executes `src/*.py` with a `mssparkutils` shim and `storage_account = "local"`. |

Run only static and pure unit tests:
```bash
python -m pytest tests/ -m "not spark" -q
```

> **Note:** the dry-run tests require a Python version compatible with PySpark 3.4.1 (e.g. 3.10–3.11). On macOS ARM, use an x86_64 Python or a Linux/x86 container until PySpark ARM support is complete.

---

## Scale tiers

### Sales domain

| Tier | Customers | Products | Stores | Orders | Pool suggestion |
|---|---|---|---|---|---|
| `xs` | 1,000 | 100 | 10 | 10,000 | Small, 3 nodes |
| `s`  | 10,000 | 1,000 | 100 | 1,000,000 | Small, 3–5 nodes |
| `m`  | 100,000 | 10,000 | 1,000 | 50,000,000 | Medium, 3–10 nodes |
| `l`  | 1,000,000 | 100,000 | 10,000 | 1,000,000,000 | Large, 10+ nodes |

Default is `s`. The `l` tier may exceed the 100,000,000-wide order_id key space if compressed into a short date range; use it only for scale tests and adjust `MAX_DAY_ORDERS` in `nb_gen_fact_orders` if needed.

### Financial domain

| Tier | Parties | Accounts | KYC records | Transactions/day | Pool suggestion |
|---|---|---|---|---|---|---|
| `xs` | 1,000 | 1,500 | 4,000 | 3,000 | Small, 3 nodes |
| `s`  | 10,000 | 15,000 | 40,000 | 30,000 | Small, 3–5 nodes |
| `m`  | 100,000 | 150,000 | 400,000 | 300,000 | Medium, 3–10 nodes |
| `l`  | 1,000,000 | 1,500,000 | 4,000,000 | 3,000,000 | Large, 10+ nodes |

---

## Data quality and audit

- Every notebook writes a row to `control.ctl_run_audit`.
- Every silver/gold notebook runs a DQ gate and writes results to `control.ctl_dq_results`.
- Failing `fail`-severity DQ rules raise an exception, causing the pipeline activity to fail.
- Bad rows are written to `_quarantine/sl_*`.

---

## Defect rates (bronze)

The order generator injects realistic imperfections into the raw JSON landing zone:

| Defect | Default rate |
|---|---|
| Null `unit_price` / `discount_pct` | 3% |
| Duplicate rows | 0.5% |
| Orphan foreign key (`customer_id`) | 0.2% |
| Out-of-range `order_amount` | 0.1% |
| Malformed whitespace in `status` | 1% |
| Incremental updates to existing orders | 5% |

Silver/gold logic has corresponding handling (coalesce, dedupe, quarantine, unknown-member fallback).

---

## Security

- No account keys, SAS tokens, connection strings, or passwords are embedded in the generated artifacts.
- Storage account names are parameterised; use `config/parameters.{dev,prod}.json` or pipeline parameters.
- For Key Vault secrets, use `mssparkutils.credentials.getSecret(...)` inside notebooks at runtime.

---

## Forward compatibility (Spark 3.5)

- Avoided Delta 3.x-only syntax (`CLUSTER BY`, UniForm, identity columns, type widening, row tracking, variant).
- Avoided `TimestampNTZ`, deletion vectors, and column mapping that raise the Delta protocol version.
- Used `mssparkutils` directly; for a 3.5/Fabric migration, wrap these calls in a single `common/platform.py` module.
- Re-verify `%%configure` keys and `spark.microsoft.delta.optimizeWrite.*` settings when moving to Spark 3.5.

---

## Building from source

The `notebook/*.json` files are generated from `src/*.py` to keep the Python easy to review and edit.

```bash
python build_notebooks.py
python build_pipelines.py
```

---

## License and data safety

All data is synthetic. No real customer extracts, national IDs, credit card numbers, or real personal identifiers are generated. Names, emails, phone numbers, and addresses use RFC 2606 / RFC 5737 documentation ranges.
