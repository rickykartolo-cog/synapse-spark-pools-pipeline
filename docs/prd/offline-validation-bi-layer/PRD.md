# PRD: Offline Validation and Industry-Agnostic BI Layer

## 1. Problem Statement

The existing Azure Synapse Spark 3.4 mock data warehouse is sales-specific and can only be fully exercised inside a live Synapse workspace. Two gaps need to be closed:

1. **No local/offline validation**: developers and CI cannot verify notebook, pipeline, DDL, and ETL correctness without provisioning Spark pools and ADLS storage, which is slow and expensive.
2. **No BI-ready industry-agnostic domain**: the current star-schema (`fact_orders`, `fact_inventory`) is retail-oriented. The repository needs a second, generic customer/account/KYC/transaction domain that demonstrates how bronze/silver/gold layers serve BI reporting across industries.

This PRD specifies a local validation harness and a new `fin_*` domain added side-by-side with the existing sales pipeline.

## 2. Proposed Solution

### 2.1 Offline validation harness

Introduce a `pytest`-based test suite under `tests/` that can be executed on a developer laptop or CI agent. It has three layers:

| Layer | File(s) | What it validates | Runtime requirements |
|---|---|---|---|
| **Static checks** | `tests/test_static.py` | JSON parsing, notebook schema (`%%configure` first, exactly one `parameters` cell, `mssparkutils.notebook.exit` last), pipeline activity reference integrity, parameter mapping completeness, forbidden patterns, DDL/notebook schema alignment. | Python only. |
| **Unit tests** | `tests/test_unit.py` | Pure helper functions (date math, key generation, hash/weight expressions) and isolated Spark DataFrame transformations (deduplication, SCD2 merge logic, quarantine rules). | Python + `pyspark` (no Delta required for helpers). |
| **Dry-run tests** | `tests/test_dry_run.py` | Execute `src/*.py` notebook sources locally with a small Spark 3.4 + Delta 2.4 session and a `notebookutils`/`mssparkutils` shim, using `storage_account = "local"` to write to a temporary directory. | Java 11, Spark 3.4, Delta 2.4. |

The harness must validate **both** the existing `sales_*` and new `fin_*` artifacts.

#### Local portability strategy

- Provide a minimal `notebookutils.py` shim in the test path that exposes `mssparkutils.runtime.context`, `mssparkutils.env.getPoolName()`, and `mssparkutils.notebook.exit()` compatible with the notebook source.
- When `storage_account == "local"`, the `LAKE` variable resolves to a temporary local directory instead of `abfss://lake@{storage_account}.dfs.core.windows.net`.
- Production notebooks (`src/*.py` and generated `notebook/*.json`) remain unchanged; the shim is injected at test time via `PYTHONPATH` or `conftest.py`.

#### Static check rules

- Notebook JSON must parse and match the expected cell sequence: `%%configure`, `parameters` cell, logic cells, final `mssparkutils.notebook.exit(json.dumps(...))`.
- Pipeline JSON activities must reference notebooks that exist in `notebook/*.json` and pass only parameters declared in the notebook's `parameters` cell.
- Forbid: `dbutils`, `dbfs:/`, `/mnt/`, `s3://`, `gs://`, `spark.databricks.delta*`, Delta 3.x-only syntax (`CLUSTER BY`, `UNIFORM`, `TYPE WIDENING`, identity columns, row tracking, variant), `monotonically_increasing_id` for keys, `sys.exit`, `%pip install`, and embedded secrets.
- Require: `spark.sql.session.timeZone = "UTC"`, `spark.microsoft.delta.optimizeWrite.enabled = true`, `format("delta")` or `USING DELTA` for all writes, idempotency markers (`replaceWhere`, `MERGE`, `OVERWRITE` where appropriate), audit and DQ writes to `control` tables.

### 2.2 Industry-agnostic financial domain

Add a complete customer/account/KYC/transaction domain using a **`fin_** prefix, side-by-side with the existing sales domain. This preserves the validated sales work while providing a generic BI-ready star-schema.

#### Databases and tables

| Zone | Database | Tables |
|---|---|---|
| Bronze | `fin_bronze` | `br_party`, `br_party_account`, `br_party_kyc_record`, `br_account_transaction` |
| Silver | `fin_silver` | `sl_party`, `sl_party_account`, `sl_party_kyc_record`, `sl_account_transaction` |
| Gold | `fin_gold` | `dim_party` (SCD2), `dim_account` (SCD2), `dim_kyc_type`, `dim_date` (reuse or mirror), `fact_account_transaction`, `fact_kyc_status`, `fact_balance_snapshot` |

#### Artifacts to generate

A full mirror of the sales artifact pattern:

- `ddl/06_fin_bronze_tables.sql`, `ddl/07_fin_silver_tables.sql`, `ddl/08_fin_gold_tables.sql`
- `src/nb_fin_configure_lake.py`, `src/nb_fin_gen_dim_party.py`, `src/nb_fin_gen_dim_account.py`, `src/nb_fin_gen_dim_kyc_type.py`, `src/nb_fin_gen_fact_account_transaction.py`, `src/nb_fin_gen_fact_kyc_status.py`, `src/nb_fin_gen_fact_balance_snapshot.py`
- `src/nb_fin_bronze_land_party.py`, `src/nb_fin_bronze_land_account.py`, `src/nb_fin_bronze_land_kyc.py`, `src/nb_fin_bronze_land_transaction.py`
- `src/nb_fin_silver_merge_party.py`, `src/nb_fin_silver_merge_account.py`, `src/nb_fin_silver_merge_kyc.py`, `src/nb_fin_silver_merge_transaction.py`
- `src/nb_fin_gold_build_fact_account_transaction.py`, `src/nb_fin_gold_build_fact_kyc_status.py`, `src/nb_fin_gold_build_fact_balance_snapshot.py`
- Corresponding `notebook/nb_fin_*.json` artifacts and `pipeline/pl_fin_seed_mock_warehouse.json`, `pipeline/pl_fin_daily_load.json`.
- `sqlscript/vw_fin_gold_serverless.sql` with views such as `vw_fin_customer_summary`, `vw_fin_account_transactions`, `vw_fin_kyc_status_current`.

#### Domain semantics

| Entity | Generic meaning | Example BI use |
|---|---|---|
| `party` | Any individual or organization: customer, member, patient, subscriber, account holder. | Customer 360, KYC coverage. |
| `account` | A contractual relationship with the party: bank account, policy, membership. | Account balances, status snapshots. |
| `kyc_type` | Reference data for know-your-custom check types (identity, address, sanctions, PEP). | KYC completion reporting. |
| `fact_account_transaction` | Monetary or non-monetary events on an account. | Transaction volume, flow-of-funds. |
| `fact_kyc_status` | Periodic snapshot of KYC completion per party. | Compliance dashboards. |
| `fact_balance_snapshot` | End-of-day or point-in-time account balance. | Balance trends, exposure. |

#### Key design points

- Surrogate keys use `spark.range`/`xxhash64`/`pmod` with a seed, matching the existing deterministic generation pattern.
- SCD2 applies to `dim_party` and `dim_account`.
- `dim_kyc_type` is SCD1 reference data.
- `fact_account_transaction` is an additive transaction fact.
- `fact_kyc_status` and `fact_balance_snapshot` are periodic snapshot facts, keyed by `date_key` + `party_sk`/`account_sk`.
- Bronze tables are partitioned by `ingest_date`.
- Gold fact tables are not partitioned at the default `s` tier (under the ~1 GB threshold) and use `replaceWhere` on `date_key` for idempotency.

### 2.3 Shared helper module

To enable unit tests, extract pure, deterministic functions from notebooks into a new `src/common/` package (or `pipeline/` if that conflicts with the existing folder):

- `date_utils.py` — date range, `date_key` generation, SCD2 date math.
- `key_utils.py` — deterministic id/key generation from a base, seed, and day offset.
- `hash_utils.py` — `xxhash64`-based attribute selection, weighted categorical assignment.
- `spark_transforms.py` — reusable DataFrame transformations (dedupe by natural key, SCD2 merge, quarantine, unknown-member fallback).

Sales and financial notebooks import these helpers. Unit tests target the module directly; dry-run tests exercise the notebooks end-to-end.

## 3. User Journeys

### 3.1 Local developer making a notebook change

1. Engineer edits `src/nb_fin_silver_merge_transaction.py`.
2. Runs `pytest tests/ -q` locally.
3. Static checks confirm JSON can be regenerated and no forbidden patterns were introduced.
4. Unit tests confirm the deduplication helper still behaves correctly.
5. Dry-run test executes the modified notebook with `storage_account = "local"` and asserts the silver table has expected row counts and no null natural keys.
6. Engineer regenerates `notebook/*.json` with `build_notebooks.py` and commits.

### 3.2 CI validation on a pull request

1. PR adds new `fin_*` artifacts.
2. GitHub Actions / Azure DevOps pipeline installs Python dependencies, downloads Spark 3.4 + Delta 2.4, and runs `pytest tests/`.
3. Static checks fail fast if JSON is malformed or a pipeline references a missing notebook.
4. Unit and dry-run tests execute against the local shim.
5. PR is blocked if any layer fails.

### 3.3 BI analyst consuming the financial domain

1. Data engineer runs `pl_fin_seed_mock_warehouse` in Synapse to populate `fin_gold`.
2. Analyst queries `finance_gold.vw_fin_customer_summary` from the serverless SQL pool.
3. Dashboard connects to the view and builds charts for KYC completion and account balances without needing to understand bronze/silver internals.

### 3.4 Adding a new domain in the future

1. Team copies the `fin_*` pattern (DDL, notebooks, pipeline, views) and renames the prefix.
2. They add the new artifact names to the static validation allow-lists.
3. They run `pytest tests/` to confirm the new domain works locally before importing into Synapse.

### 3.5 Edge cases

- **Local Spark not installed**: `pytest` markers allow `pytest -m "not spark"` to run static and pure unit tests only; dry-run tests are skipped.
- **Rerun dry-run**: the local shim cleans the temporary directory between tests or uses unique `run_id` values to avoid cross-test pollution.
- **Notebook source syntax error**: `test_static.py` parses the logic cells with `ast` and reports the exact file and line.
- **Scale tier mismatch**: dry-run tests use `scale_tier = "xs"` (e.g. 1,000 parties, 100 accounts) to keep local execution under one minute.
- **Missing dimension data during gold dry-run**: gold notebooks must handle `-1` unknown member fallback; tests assert this.

## 4. Constraints

- **Runtime target**: Azure Synapse Spark 3.4 / Delta Lake 2.4. All code must remain compatible with Delta 2.4 and avoid Delta 3.x-only features.
- **No secrets in artifacts**: validation must enforce that no storage keys, SAS tokens, or connection strings are committed.
- **Production notebooks unchanged**: the local test strategy must not require rewriting production notebooks; the `notebookutils` shim is injected at test time.
- **Existing sales artifacts preserved**: the financial domain is additive; no existing sales notebook, pipeline, or DDL is removed.
- **Storage abstraction**: production notebooks continue to use `abfss://lake@{storage_account}.dfs.core.windows.net`; local tests use a special `storage_account = "local"` value.
- **CI-friendly**: the test suite must produce machine-readable output (`pytest` JUnit XML, coverage) and be runnable in GitHub Actions or Azure DevOps.

## 5. Decisions Log

| Decision | Alternatives | Chosen option | Reasoning |
|---|---|---|---|
| Relationship to sales domain | Replace sales; add generic semantic layer; add domain side-by-side | **Add financial domain side-by-side** (`fin_*`) | Preserves validated sales work while demonstrating a generic BI domain. |
| Financial domain scope | Core customer + KYC only; customer + account + transactions; generic party events | **Customer + account + transactions** | Provides a complete star-schema for BI and matches the user's banking examples. |
| Artifact depth for new domain | DDL/views only; DDL + generator; full notebooks + pipelines + DDL + views | **Full mirror of sales artifact set** | End-to-end pipeline is required to populate bronze/silver/gold tables for BI. |
| Naming convention | `finance_*`; `enterprise_*`; configurable `{domain}_*` | **`fin_*` prefix** | User explicitly requested `fin_*`; concise and domain-clear. |
| Offline validation depth | Static only; static + dry-run; static + unit tests | **Static + pure helper unit tests + isolated Spark tests + full notebook dry-run** | User wants full confidence without Synapse. Each layer catches a different class of defect. |
| Local portability strategy | Refactor to platform core; generate local notebook variants; `mssparkutils` shim | **`mssparkutils` shim + `storage_account = "local"`** | Fastest to implement and keeps production notebooks unchanged. |
| BI reporting output | Serverless SQL views; views + metrics YAML; Power BI dataset | **Serverless SQL views only** | User wants simplest, tool-agnostic BI consumption path. |
| Validation harness | `pytest` in `tests/`; `python validate.py`; both | **`pytest` in `tests/`** (`test_static.py`, `test_unit.py`, `test_dry_run.py`) | Standard Python test harness, CI-friendly. |
| Validation coverage | Sales only; fin only; both | **Both sales and financial** | User wants full repo protection. |
| Helper extraction | Inline in notebooks; shared `src/common/` module | **Shared `src/common/` module** | Required for pure unit tests and future domain reuse. |

## 6. Out of Scope

- **Production deployment automation**: provisioning Synapse workspaces, Spark pools, or ADLS accounts is not covered.
- **Real-time/streaming ingestion**: this PRD covers batch pipelines only.
- **Power BI / Tableau report files**: only SQL views are delivered; BI tool-specific artifacts are excluded.
- **Security/RBAC implementation**: assumes existing storage-blob-data-contributor access; no IAM policies or Key Vault integration beyond current patterns.
- **Cost optimization / auto-scaling**: Spark pool sizing recommendations remain advisory.
- **Spark 3.5 migration**: artifacts must remain Delta 2.4 compatible; migration is a separate effort.
- **Data lineage / catalog integration**: no integration with Purview, Unity Catalog, or dbt.
- **Advanced data quality framework**: DQ is implemented as control-table rows and pass/fail assertions; no `great_expectations` or Soda-specific configuration.

## 7. Success Criteria

- `pytest tests/` passes locally on a machine with Python and (optionally) Spark 3.4 + Delta 2.4.
- Static checks fail within seconds if a notebook or pipeline is malformed or references a missing artifact.
- Unit tests run in seconds and cover deterministic helpers and core Spark transformations.
- Dry-run tests produce real local Delta tables for both `sales_*` and `fin_*` notebooks at `xs` scale.
- New `fin_gold` tables can be queried through serverless SQL views for BI reporting.
- No existing `sales_*` artifact is broken or removed.
