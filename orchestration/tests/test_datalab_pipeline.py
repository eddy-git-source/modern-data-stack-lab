"""The DAG helpers, without Airflow: tasks come from the loader YAML, commands are quoted."""

from pathlib import Path

import datalab_pipeline as pipeline
from datalab_loader.config import load_config

REPO = Path(__file__).resolve().parents[2]


def test_one_spec_per_loader_table_with_its_source_type() -> None:
    config = load_config(REPO / "loader" / "config")
    specs = pipeline.table_specs(REPO / "loader" / "config" / "tables")
    assert {s.name: s.source_type for s in specs} == {
        name: table.source_type for name, table in config.tables.items()
    }
    assert any(s.source_type == "kafka" for s in specs)


def test_a_new_yaml_file_adds_a_table(tmp_path: Path) -> None:
    (tmp_path / "b.yaml").write_text("name: b\nsource_type: kafka\n", encoding="utf-8")
    (tmp_path / "a.yaml").write_text("name: a\n", encoding="utf-8")
    assert pipeline.table_specs(tmp_path) == [
        pipeline.TableSpec("a", "postgres"),
        pipeline.TableSpec("b", "kafka"),
    ]


def test_command_runs_the_tool_from_the_datalab_venv_with_quoted_arguments() -> None:
    line = pipeline.command("loader", "run", "--table", "x; rm -rf /")
    assert line == f"{pipeline.BIN / 'loader'} run --table 'x; rm -rf /'"
