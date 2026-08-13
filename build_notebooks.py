#!/usr/bin/env python3
"""Convert src/nb_*.py source notebooks into Synapse notebook JSON artifacts.

Source format:
  # %%                     -> new code cell
  # %% [markdown]          -> new markdown cell
  # %% tags=["parameters"] -> new code cell with metadata tags
  # %% configure           -> new code cell with tags ["configure"] (legacy synonym)

Usage: python build_notebooks.py
"""

import json
import os
import re
from pathlib import Path

SRC_DIR = Path(__file__).parent / "src"
OUT_DIR = Path(__file__).parent / "notebook"

DEFAULT_KERNEL = "synapse_pyspark"
DEFAULT_FOLDER = "pipeline"


def split_cells(text: str):
    """Split notebook source into (cell_type, metadata, source_lines)."""
    # Strip leading '# folder: <name>' comments; they are notebook metadata, not a cell.
    text = re.sub(r"^#\s*folder:\s*\S+\n", "", text.lstrip("\n"))
    cells = []
    current_type = "code"
    current_meta = {}
    current_lines = []

    cell_header = re.compile(r"^#\s*%%\s*(.*)$")

    def flush():
        if current_lines:
            cells.append((current_type, current_meta, current_lines))

    for raw_line in text.splitlines():
        m = cell_header.match(raw_line)
        if m:
            flush()
            current_type = "code"
            current_meta = {}
            current_lines = []
            rest = m.group(1).strip()
            if rest.lower() == "markdown":
                current_type = "markdown"
            elif rest.lower() == "configure":
                current_meta = {"tags": ["configure"]}
            elif rest:
                # evaluate as python literal if possible, e.g. tags=["parameters"]
                try:
                    current_meta = eval(f"dict({rest})")
                except Exception:
                    current_meta = {"title": rest}
        else:
            current_lines.append(raw_line)

    flush()
    return cells


def build_notebook(notebook_name: str, folder: str, source_text: str) -> dict:
    cells_raw = split_cells(source_text)
    cells = []
    for cell_type, meta, lines in cells_raw:
        source = [line + "\n" for line in lines]
        # Remove trailing blank lines from last cell source for tidy JSON
        while source and source[-1].strip() == "":
            source.pop()
        if source and not source[-1].endswith("\n"):
            source[-1] += "\n"
        cells.append({
            "cell_type": cell_type,
            "metadata": meta,
            "source": source,
            "outputs": [],
            "execution_count": None
        })

    return {
        "name": notebook_name,
        "properties": {
            "description": f"Generated Synapse notebook: {notebook_name}",
            "folder": {"name": folder},
            "nbformat": 4,
            "nbformat_minor": 2,
            "bigDataPool": {
                "referenceName": "sparkpool34",
                "type": "BigDataPoolReference"
            },
            "sessionProperties": {
                "driverMemory": "28g",
                "driverCores": 4,
                "executorMemory": "28g",
                "executorCores": 4,
                "numExecutors": 2,
                "conf": {
                    "spark.dynamicAllocation.enabled": "false",
                    "spark.dynamicAllocation.minExecutors": "2",
                    "spark.dynamicAllocation.maxExecutors": "2",
                    "spark.sql.session.timeZone": "UTC"
                }
            },
            "metadata": {
                "saveOutput": True,
                "enableDebugMode": False,
                "kernelspec": {
                    "name": DEFAULT_KERNEL,
                    "display_name": "Synapse PySpark"
                },
                "language_info": {"name": "python"}
            },
            "cells": cells
        }
    }


def main():
    OUT_DIR.mkdir(exist_ok=True)
    for src_file in sorted(SRC_DIR.glob("nb_*.py")):
        notebook_name = src_file.stem
        folder = DEFAULT_FOLDER
        # folder hint from first comment line like # folder: setup
        text = src_file.read_text()
        folder_match = re.search(r"^#\s*folder:\s*(\S+)", text, re.MULTILINE)
        if folder_match:
            folder = folder_match.group(1)
        nb = build_notebook(notebook_name, folder, text)
        out_path = OUT_DIR / f"{notebook_name}.json"
        out_path.write_text(json.dumps(nb, indent=2) + "\n")
        print(f"Generated {out_path}")


if __name__ == "__main__":
    main()
