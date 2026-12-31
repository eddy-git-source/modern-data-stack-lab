"""Shared pieces of the datalab DAGs. No Airflow import here: unit-tested without Airflow.

The tools (datagen, loader, dbt) run as command lines from their own virtualenv, in the
repository mounted on REPO (ADR 0009): Airflow orchestrates, it does not import our code.
"""

import os
import shlex
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

import yaml

REPO = Path(os.environ.get("DATALAB_REPO", "/opt/datalab"))
# Commands run in the Linux container: a POSIX path, whatever the OS that imports this module.
BIN = PurePosixPath(os.environ.get("DATALAB_BIN", "/opt/datalab-venv/bin"))
TABLES_DIR = REPO / "loader" / "config" / "tables"

# DuckDB accepts a single writer: every task that opens the warehouse takes the only slot.
# With Snowflake (phase 4b) the pool can grow to load tables in parallel.
WAREHOUSE_POOL = "warehouse"


@dataclass(frozen=True)
class TableSpec:
    name: str
    source_type: str  # postgres | kafka


def table_specs(tables_dir: Path = TABLES_DIR) -> list[TableSpec]:
    """Tables of the loader configuration: adding a YAML file adds a load task."""
    specs = []
    for path in sorted(tables_dir.glob("*.yaml")):
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        specs.append(TableSpec(document["name"], document.get("source_type", "postgres")))
    return specs


def command(tool: str, *args: str) -> str:
    """A shell command line for one of our tools, arguments quoted."""
    return shlex.join([str(BIN / tool), *args])
