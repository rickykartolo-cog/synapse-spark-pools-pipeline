"""End-to-end dry-run tests that execute notebook sources with a local Spark session."""

import re
import sys
from pathlib import Path

import pytest

from notebookutils import NotebookExit

ROOT = Path(__file__).parent.parent
SRC_DIR = ROOT / "src"


def split_cells(text: str):
    """Split notebook source into (metadata, source_lines)."""
    text = re.sub(r"^#\s*folder:\s*\S+\n", "", text.lstrip("\n"))
    cells = []
    current_meta = {}
    current_lines = []
    header = re.compile(r"^#\s*%%\s*(.*)$")

    def flush():
        if current_lines:
            cells.append((current_meta, current_lines))

    for raw_line in text.splitlines():
        m = header.match(raw_line)
        if m:
            flush()
            current_meta = {}
            current_lines = []
            rest = m.group(1).strip()
            if rest.lower() == "markdown":
                current_meta = {"cell_type": "markdown"}
            elif rest.lower() == "configure":
                current_meta = {"cell_type": "code", "tags": ["configure"]}
            elif rest:
                try:
                    current_meta = {"cell_type": "code", **eval(f"dict({rest})")}
                except Exception:
                    current_meta = {"cell_type": "code", "title": rest}
            else:
                current_meta = {"cell_type": "code"}
        else:
            current_lines.append(raw_line)
    flush()
    return cells


def run_notebook(src_path: Path, namespace, tmp_lake, **overrides):
    """Execute a notebook source file in the provided namespace.

    Returns the output passed to mssparkutils.notebook.exit.
    """
    cells = split_cells(src_path.read_text())
    assert cells, f"{src_path.name}: no cells found"

    # First cell is %%configure (JSON) - skip for local run
    first_meta, _ = cells[0]
    if first_meta.get("tags") == ["configure"] or "%%configure" in src_path.read_text().splitlines()[1]:
        cells = cells[1:]

    exit_output = None
    for meta, lines in cells:
        source = "\n".join(lines)
        if not source.strip():
            continue

        # Skip markdown cells
        if meta.get("cell_type") == "markdown":
            continue

        # Parameters cell: apply overrides and then fix LAKE for local
        if meta.get("tags") == ["parameters"]:
            # Inject overrides into namespace so the parameters cell can reference them
            for key, value in overrides.items():
                namespace[key] = value
            exec(source, namespace)
            namespace["storage_account"] = "local"
            namespace["LAKE"] = str(tmp_lake)
            continue

        try:
            exec(source, namespace)
        except NotebookExit as e:
            exit_output = e.output
            break

    return exit_output


def _table_exists(spark, table: str) -> bool:
    return table in [t.name for t in spark.catalog.listTables(table.split(".")[0])]


@pytest.mark.spark
class TestSalesSeedDryRun:
    def test_configure(self, notebook_namespace, tmp_lake):
        run_notebook(SRC_DIR / "nb_configure_lake.py", notebook_namespace, tmp_lake)
        for db in ["control", "sales_bronze", "sales_silver", "sales_gold"]:
            assert db in [d.name for d in notebook_namespace["spark"].catalog.listDatabases()]

    def test_dimensions(self, notebook_namespace, tmp_lake):
        run_notebook(SRC_DIR / "nb_configure_lake.py", notebook_namespace, tmp_lake)
        run_notebook(SRC_DIR / "nb_gen_dim_date.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-02")
        run_notebook(SRC_DIR / "nb_gen_dim_product.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812")
        run_notebook(SRC_DIR / "nb_gen_dim_store.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812")
        run_notebook(SRC_DIR / "nb_gen_dim_customer.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812", load_date="2026-08-01")
        for tbl in ["sales_gold.dim_date", "sales_gold.dim_product", "sales_gold.dim_store", "sales_gold.dim_customer"]:
            assert _table_exists(notebook_namespace["spark"], tbl)

    def test_orders_pipeline(self, notebook_namespace, tmp_lake):
        spark = notebook_namespace["spark"]
        # seed
        run_notebook(SRC_DIR / "nb_configure_lake.py", notebook_namespace, tmp_lake)
        run_notebook(SRC_DIR / "nb_gen_dim_date.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-02")
        run_notebook(SRC_DIR / "nb_gen_dim_product.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812")
        run_notebook(SRC_DIR / "nb_gen_dim_store.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812")
        run_notebook(SRC_DIR / "nb_gen_dim_customer.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812", load_date="2026-08-01")

        run_notebook(SRC_DIR / "nb_gen_fact_orders.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-01", base_date="2026-08-01",
                     scale_tier="xs", seed="20260812")
        run_notebook(SRC_DIR / "nb_bronze_land_orders.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-01")
        run_notebook(SRC_DIR / "nb_silver_merge_orders.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-01")
        run_notebook(SRC_DIR / "nb_gold_build_fact_orders.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-01")

        assert spark.table("sales_gold.fact_orders").count() > 0


@pytest.mark.spark
class TestFinSeedDryRun:
    def _skip_if_missing(self, path):
        if not path.exists():
            pytest.skip(f"{path.name} not yet generated")

    def test_configure(self, notebook_namespace, tmp_lake):
        self._skip_if_missing(SRC_DIR / "nb_fin_configure_lake.py")
        run_notebook(SRC_DIR / "nb_fin_configure_lake.py", notebook_namespace, tmp_lake)
        for db in ["control", "fin_bronze", "fin_silver", "fin_gold"]:
            assert db in [d.name for d in notebook_namespace["spark"].catalog.listDatabases()]

    def test_dimensions(self, notebook_namespace, tmp_lake):
        self._skip_if_missing(SRC_DIR / "nb_fin_configure_lake.py")
        run_notebook(SRC_DIR / "nb_fin_configure_lake.py", notebook_namespace, tmp_lake)
        run_notebook(SRC_DIR / "nb_fin_gen_dim_date.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-02")
        run_notebook(SRC_DIR / "nb_fin_gen_dim_party.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812", load_date="2026-08-01")
        run_notebook(SRC_DIR / "nb_fin_gen_dim_account.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812", load_date="2026-08-01")
        run_notebook(SRC_DIR / "nb_fin_gen_dim_kyc_type.py", notebook_namespace, tmp_lake,
                     load_date="2026-08-01")
        for tbl in ["fin_gold.dim_date", "fin_gold.dim_party", "fin_gold.dim_account", "fin_gold.dim_kyc_type"]:
            assert _table_exists(notebook_namespace["spark"], tbl)

    def test_transactions_pipeline(self, notebook_namespace, tmp_lake):
        self._skip_if_missing(SRC_DIR / "nb_fin_configure_lake.py")
        spark = notebook_namespace["spark"]
        # Dimensions
        run_notebook(SRC_DIR / "nb_fin_configure_lake.py", notebook_namespace, tmp_lake)
        run_notebook(SRC_DIR / "nb_fin_gen_dim_date.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-02")
        run_notebook(SRC_DIR / "nb_fin_gen_dim_party.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812", load_date="2026-08-01")
        run_notebook(SRC_DIR / "nb_fin_gen_dim_account.py", notebook_namespace, tmp_lake,
                     scale_tier="xs", seed="20260812", load_date="2026-08-01")
        run_notebook(SRC_DIR / "nb_fin_gen_dim_kyc_type.py", notebook_namespace, tmp_lake,
                     load_date="2026-08-01")

        # Transaction facts
        run_notebook(SRC_DIR / "nb_fin_gen_fact_account_transaction.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-01", base_date="2026-08-01",
                     scale_tier="xs", seed="20260812")
        run_notebook(SRC_DIR / "nb_fin_bronze_land_transaction.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-01")
        run_notebook(SRC_DIR / "nb_fin_silver_merge_transaction.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-01")
        run_notebook(SRC_DIR / "nb_fin_gold_build_fact_account_transaction.py", notebook_namespace, tmp_lake,
                     start_date="2026-08-01", end_date="2026-08-01")

        assert spark.table("fin_gold.fact_account_transaction").count() > 0
