"""Static validation of notebook and pipeline JSON artifacts."""

import ast
import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
NOTEBOOK_DIR = ROOT / "notebook"
PIPELINE_DIR = ROOT / "pipeline"
SRC_DIR = ROOT / "src"

FORBIDDEN_PATTERNS = [
    (r"dbutils\.", "dbutils usage"),
    (r"dbfs:/|/mnt/|s3://|gs://", "non-ABFS storage path"),
    (r"spark\.databricks\.delta", "Databricks-specific config"),
    (r"CLUSTER BY|LIQUID CLUSTERING|UNIFORM|TYPE WIDENING|IDENTITY COLUMN|ROW TRACKING|VARIANT|COORDINATED COMMITS",
     "Delta 3.x-only syntax"),
    (r"monotonically_increasing_id", "non-deterministic key generation"),
    (r"sys\.exit\(", "sys.exit"),
    (r"%pip install|pip install", "package install in notebook"),
]

REQUIRED_CONFIGURE_KEYS = [
    '"spark.sql.session.timeZone": "UTC"',
    '"spark.microsoft.delta.optimizeWrite.enabled": "true"',
]


def all_notebooks():
    return sorted(NOTEBOOK_DIR.glob("*.json"))


def all_pipelines():
    return sorted(PIPELINE_DIR.glob("*.json"))


def load_notebook(path):
    return json.loads(path.read_text())


def notebook_cells(nb):
    return nb["properties"]["cells"]


@pytest.mark.parametrize("nb_path", all_notebooks(), ids=lambda p: p.name)
def test_notebook_structure(nb_path):
    nb = load_notebook(nb_path)
    cells = notebook_cells(nb)
    assert cells, f"{nb_path.name}: no cells"

    # First cell must be %%configure
    first = cells[0]
    assert first["cell_type"] == "code"
    assert "%%configure" in "".join(first["source"]), f"{nb_path.name}: first cell is not %%configure"

    for key in REQUIRED_CONFIGURE_KEYS:
        source = "".join(first["source"])
        assert key in source, f"{nb_path.name}: missing {key} in %%configure"

    # Exactly one parameters cell
    param_cells = [c for c in cells if c.get("metadata", {}).get("tags") == ["parameters"]]
    assert len(param_cells) == 1, f"{nb_path.name}: expected 1 parameters cell, found {len(param_cells)}"

    # Last cell must exit with json.dumps
    last = cells[-1]
    assert last["cell_type"] == "code"
    assert "mssparkutils.notebook.exit(json.dumps" in "".join(last["source"]), \
        f"{nb_path.name}: last cell does not exit with json.dumps"


@pytest.mark.parametrize("nb_path", all_notebooks(), ids=lambda p: p.name)
def test_notebook_logic_compiles(nb_path):
    nb = load_notebook(nb_path)
    cells = notebook_cells(nb)
    for i, cell in enumerate(cells):
        if cell["cell_type"] != "code" or i == 0:
            continue
        if cell.get("metadata", {}).get("tags") == ["parameters"]:
            continue
        source = "".join(cell["source"])
        # Skip magic lines
        code = "\n".join(line for line in source.splitlines() if not line.startswith("%%"))
        try:
            ast.parse(code)
        except SyntaxError as e:
            pytest.fail(f"{nb_path.name} cell {i}: syntax error: {e}")


@pytest.mark.parametrize("nb_path", all_notebooks(), ids=lambda p: p.name)
def test_notebook_forbidden_patterns(nb_path):
    nb = load_notebook(nb_path)
    text = json.dumps(nb)
    for pattern, description in FORBIDDEN_PATTERNS:
        assert not re.search(pattern, text, re.IGNORECASE), \
            f"{nb_path.name}: forbidden pattern ({description}): {pattern}"


@pytest.mark.parametrize("pl_path", all_pipelines(), ids=lambda p: p.name)
def test_pipeline_references_valid_notebooks(pl_path):
    pl = json.loads(pl_path.read_text())
    activities = pl["properties"]["activities"]
    notebook_names = {p.stem for p in NOTEBOOK_DIR.glob("*.json")}

    for act in activities:
        if act["type"] != "SynapseNotebook":
            continue
        ref = act["typeProperties"]["notebook"]["referenceName"]
        assert ref in notebook_names, f"{pl_path.name}: activity {act['name']} references missing notebook {ref}"


@pytest.mark.parametrize("pl_path", all_pipelines(), ids=lambda p: p.name)
def test_pipeline_parameters_match_notebook(pl_path):
    pl = json.loads(pl_path.read_text())
    activities = pl["properties"]["activities"]

    for act in activities:
        if act["type"] != "SynapseNotebook":
            continue
        ref = act["typeProperties"]["notebook"]["referenceName"]
        nb_path = NOTEBOOK_DIR / f"{ref}.json"
        if not nb_path.exists():
            continue
        nb = load_notebook(nb_path)
        param_cell = next(
            (c for c in notebook_cells(nb) if c.get("metadata", {}).get("tags") == ["parameters"]),
            None,
        )
        assert param_cell, f"{ref}: no parameters cell"

        # Extract declared parameters from the parameters cell source
        declared = set()
        for line in param_cell["source"]:
            m = re.match(r"^([a-zA-Z_][a-zA-Z0-9_]*)\s*=", line.strip())
            if m:
                declared.add(m.group(1))

        passed = set(act["typeProperties"].get("parameters", {}).keys())
        extra = passed - declared
        assert not extra, f"{pl_path.name} -> {ref}: extra parameters {extra}"


@pytest.mark.parametrize("pl_path", all_pipelines(), ids=lambda p: p.name)
def test_pipeline_forbidden_patterns(pl_path):
    text = pl_path.read_text()
    for pattern, description in FORBIDDEN_PATTERNS:
        assert not re.search(pattern, text, re.IGNORECASE), \
            f"{pl_path.name}: forbidden pattern ({description})"


def test_all_source_files_have_json_artifact():
    """Every src/nb_*.py has a corresponding notebook/*.json."""
    src_notebooks = {p.stem for p in SRC_DIR.glob("nb_*.py")}
    json_notebooks = {p.stem for p in NOTEBOOK_DIR.glob("*.json")}
    missing = src_notebooks - json_notebooks
    assert not missing, f"Missing notebook JSON artifacts for sources: {missing}"
