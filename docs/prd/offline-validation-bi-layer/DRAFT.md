# DRAFT: Offline validation and industry-agnostic BI layer

## Problem statement

The current artifact set is a sales-specific mock data warehouse on Azure Synapse Spark 3.4. The user wants:

1. A way to validate the generated pipeline artifacts without needing an active Synapse Spark pool or ADLS account (offline / local validation).
2. A bronze/silver/gold table model that is industry-agnostic and clearly serves BI reporting, with examples such as `customer`, `kyc`, etc.

These two goals may be delivered as an extension to the existing sales pipeline, as a new generic-domain pipeline, or as a validation harness around the existing artifacts. This PRD will resolve that through the interview process.

## Current-state context

Existing artifacts:

- `/notebook/*.json` — 17 Synapse notebooks (configuration, mock generation, ETL, maintenance, DQ report).
- `/pipeline/*.json` — 2 Synapse pipelines (`pl_seed_mock_warehouse`, `pl_daily_sales_load`).
- `/ddl/*.sql` — canonical CREATE statements for `control`, `sales_bronze`, `sales_silver`, `sales_gold`.
- `/src/*.py` and `build_notebooks.py` / `build_pipelines.py` — editable sources and generators.
- `/config/parameters.{dev,prod}.json` — sample pipeline parameters.

The existing schema is sales-oriented:

- **Bronze**: `br_orders`, `br_inventory` (raw-ish JSON landing).
- **Silver**: `sl_orders`, `sl_inventory` (cleansed, deduped, typed).
- **Gold**: `dim_date`, `dim_customer` (SCD2), `dim_product` (SCD1), `dim_store`, `fact_orders`, `fact_inventory`.

## Proposed solution (initial, subject to interview)

### Goal 1: offline validation

Add a local validation harness runnable from any developer machine / CI agent that can check the artifacts without submitting jobs to Synapse. Candidate scopes:

- **Level 1 — static artifact checks**: JSON schema validation for notebook and pipeline files, parameter completeness, reference checks (pipeline activities reference notebooks that exist, notebooks reference parameters defined in their parameters cell), and forbidden-pattern scans (Delta 3.x syntax, `dbutils`, non-ABFS paths, secrets, mixed-case identifiers, etc.).
- **Level 2 — logical / SQL checks**: Parse DDL SQL and notebook Python cells to verify table schemas match between DDL and notebooks, Delta format is used everywhere, idempotency keywords (`replaceWhere`, `MERGE`, `OVERWRITE`) are present, and audit/DQ writes are emitted.
- **Level 3 — local Spark dry-run**: Use `pyspark` (or `delta-spark`) locally to execute the generator/ETL logic against a local file system with small scale tiers, producing real bronze/silver/gold tables that can be asserted against. This requires Spark 3.4 + Delta 2.4 runtime locally.

The harness should be integrated into a `validate.py` (or `pytest`) command and CI, and should fail with a clear report.

### Goal 2: industry-agnostic BI layer

**Decision**: Add a customer/account/KYC/transaction domain side-by-side with the existing sales pipeline. The concrete blueprint is:

| Zone | Tables | Purpose |
|---|---|---|
| Bronze | `finance_bronze.br_party`, `finance_bronze.br_party_account`, `finance_bronze.br_party_kyc_record`, `finance_bronze.br_account_transaction` | Land raw source data with minimal typing, partitioned by `ingest_date`. |
| Silver | `finance_silver.sl_party`, `finance_silver.sl_party_account`, `finance_silver.sl_party_kyc_record`, `finance_silver.sl_account_transaction` | Cleansed, deduped, typed, with quarantine and SCD-appropriate keys. |
| Gold | `finance_gold.dim_party` (SCD2), `finance_gold.dim_account` (SCD2), `finance_gold.dim_kyc_type`, `finance_gold.fact_account_transaction`, `finance_gold.fact_kyc_status`, `finance_gold.fact_balance_snapshot` | Conformed star-schema for BI reporting across customer, account, and KYC. |

This model supports star-schema BI reporting (Power BI, Tableau, serverless SQL) while staying generic enough to represent customers, accounts, members, subscribers, patients, etc.

## User journeys (initial list)

1. **Local developer / CI**: Runs `python validate.py` after editing `src/*.py`; gets a pass/fail report with exact line-level issues.
2. **Data engineer onboarding**: Follows README to run validation locally before importing anything into Synapse.
3. **BI analyst**: Connects to gold tables/views to build reports without needing to understand bronze/silver internals.
4. **Pipeline maintainer**: Adds a new notebook and uses validation to confirm pipeline JSON references, parameter passing, and idempotency rules are met.
5. **Reviewer**: In a PR, the validation run confirms no Delta 3.x-only syntax or forbidden patterns were introduced.

## Constraints (discovered so far)

- Runtime is **Azure Synapse Spark 3.4 / Delta Lake 2.4**; validation must not inadvertently require Delta 3.x features.
- No secrets or storage account keys are embedded in artifacts; validation must enforce this.
- Existing generator/ETL code uses `mssparkutils` (Synapse-specific) and `abfss://` paths; a local dry-run would require mocking `mssparkutils` or extracting logic into a platform-agnostic core.
- The existing sales pipeline is already complete and validated; any BI-agnostic layer must either coexist or be a deliberate replacement.

## Decisions log (assumptions to resolve)

| Decision | Alternatives | Current assumption | Reasoning |
|---|---|---|---|
| Scope of offline validation | Static only; static + local Spark dry-run; static + unit tests | **Decision**: Static artifact checks + notebook unit tests (pure helpers + isolated Spark DataFrame tests) + local Spark dry-run | User wants full confidence without touching Synapse. Static catches structural issues, unit tests catch logic, dry-run catches full notebook Spark/Delta behavior. |
| BI-agnostic domain | Replace sales with party/KYC/transaction; or add generic semantic layer on top of sales; or add financial facts side-by-side | **Decision**: Add a financial/banking-style domain (`party`/`account`/`kyc`/`transaction`) side-by-side with sales | User wants customer/KYC-style tables and explicitly prefers financial/banking fact tables over sales facts. |
| Relationship to existing sales artifacts | Replace sales entirely; add generic domain side-by-side | **Decision**: Add financial/banking facts side-by-side with the existing sales pipeline (e.g., a separate `finance_bronze`/`finance_silver`/`finance_gold` database set or `kyc_*` prefixes) | Preserves validated sales work; new domain demonstrates industry-agnostic financial/BI reporting without breaking existing examples. |
| New domain naming | `finance_*`; `enterprise_*`; configurable `{domain}_*` | **Decision**: Use `fin_*` prefix — `fin_bronze`, `fin_silver`, `fin_gold` databases and `nb_fin_*` notebook files | User explicitly prefers `fin_*`; concise and clearly identifies the financial domain without being tied to a specific product name. |
| Local dry-run feasibility | Mock `mssparkutils` and `abffs`; or refactor to a platform core + Synapse adapter; or generate local notebook variants | **Decision**: Provide a local `mssparkutils` / `notebookutils` shim and override `storage_account` to a local path (e.g. `storage_account = "local"`) for tests | Fastest to implement and keeps production notebooks unchanged. Local Spark can read/write local paths when `storage_account` is a special local value. |
| Validation entry point | `pytest` in `tests/`; `python validate.py`; both | **Decision**: `pytest` in `tests/` with `test_static.py`, `test_unit.py`, `test_dry_run.py` | User prefers standard Python test harness; CI can run `pytest` directly. |
| Validation coverage | Sales only; fin only; both | **Decision**: Static checks, unit tests, and dry-runs cover both `sales_*` and `fin_*` artifacts | User wants full repo protection; test runtime is acceptable. |

## Open questions status

All major questions resolved during the interview. Remaining details (e.g. exact KYC status values, account type enumerations, default scale-tier volumes for the financial domain) will be specified in PRD.md as reasonable defaults and can be tuned during implementation.

## Notes for PRD synthesis

- Static checks must cover both `notebook/*.json` and `pipeline/*.json`.
- Unit tests require extracting pure helper functions into a shared `pipeline/` or `src/common/` module and adding isolated Spark DataFrame tests.
- Dry-run tests execute `src/*.py` (and `src/fin_*.py`) with a local Spark session and a `notebookutils` shim; `storage_account = "local"` maps `abfss://...` to a temporary local directory.
- New financial domain artifacts mirror the sales structure: generators → bronze → silver → gold → serverless views.

## Out of scope (draft)

- Writing the actual implementation code before PRD approval.
- Real-time streaming or event-hub ingestion.
- Production deployment to a live Synapse workspace.
- Cost optimization or auto-scaling rules for Spark pools.
- Security policies / RBAC beyond the existing storage-blob-data-contributor assumption.
