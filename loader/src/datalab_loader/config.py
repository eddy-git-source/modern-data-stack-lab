"""YAML configuration: `loader.yaml` (global) + `tables/<name>.yaml` (one file per table).

Adding a table means adding a YAML file, not code. Unknown keys are rejected.
"""

import re
from enum import StrEnum
from pathlib import Path
from typing import Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from datalab_loader.columns import Column, UnsupportedTypeError

_QUALIFIED = re.compile(r"^\w+\.\w+$")
_IDENT = re.compile(r"^\w+$")
_TOPIC = re.compile(r"^[\w.-]+$")


class LoadMode(StrEnum):
    FULL_REFRESH = "full_refresh"
    INCREMENTAL = "incremental"
    MERGE = "merge"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ColumnConfig(_Strict):
    """A column of a source without a catalogue (Kafka): the YAML is the contract."""

    name: str = Field(pattern=r"^\w+$")
    type: str = Field(description="PostgreSQL type name, e.g. bigint, text, numeric")
    precision: int | None = None
    scale: int | None = None
    nullable: bool = True

    def to_column(self) -> Column:
        return Column(self.name, self.type, self.precision, self.scale)


class KafkaTableConfig(_Strict):
    dead_letter_topic: str | None = Field(
        default=None, pattern=r"^[\w.-]+$", description="Unreadable messages; none = fail"
    )
    max_messages: int = Field(default=1_000_000, ge=1, description="Per run (micro-batch)")


class TableConfig(_Strict):
    name: str
    source_type: Literal["postgres", "kafka"] = "postgres"
    source: str = Field(description="postgres: schema.table; kafka: topic")
    target: str = Field(description="Target table name in the RAW schema")
    primary_key: tuple[str, ...] = Field(min_length=1)
    mode: LoadMode
    watermark_column: str | None = None
    columns: tuple[ColumnConfig, ...] = ()
    kafka: KafkaTableConfig | None = None

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.source_type == "postgres":
            if not _QUALIFIED.match(self.source):
                raise ValueError(f"source must be 'schema.table', got {self.source!r}")
            if self.columns or self.kafka:
                raise ValueError("columns and kafka only apply to kafka sources")
        else:
            self._check_kafka()
        # Identifiers end up in generated SQL: plain word characters only.
        for ident in (self.name, self.target, *self.primary_key, self.watermark_column or "x"):
            if not _IDENT.match(ident):
                raise ValueError(f"invalid identifier {ident!r}")
        if self.mode is LoadMode.INCREMENTAL and self.watermark_column is None:
            raise ValueError("incremental mode requires watermark_column")
        return self

    def _check_kafka(self) -> None:
        if not _TOPIC.match(self.source):
            raise ValueError(f"invalid topic {self.source!r}")
        if not self.columns:
            raise ValueError("a kafka source needs its columns (the message contract)")
        names = [c.name for c in self.columns]
        for required in (*self.primary_key, self.watermark_column):
            if required is not None and required not in names:
                raise ValueError(f"{required!r} must be a declared column")
        for column in self.columns:
            try:
                _ = column.to_column().arrow_type
            except UnsupportedTypeError as exc:
                raise ValueError(str(exc)) from None

    @property
    def source_schema(self) -> str:
        return self.source.split(".")[0]

    @property
    def source_table(self) -> str:
        return self.source.split(".")[1]

    def supports(self, mode: LoadMode) -> bool:
        return mode is not LoadMode.INCREMENTAL or self.watermark_column is not None


class RetryConfig(_Strict):
    attempts: int = Field(default=3, ge=1)
    base_delay_seconds: float = Field(default=1.0, ge=0)


class DestinationConfig(_Strict):
    type: Literal["duckdb"] = "duckdb"
    path: Path = Path("data/local_warehouse.duckdb")
    raw_schema: str = Field(default="RAW", pattern=r"^\w+$")
    audit_schema: str = Field(default="AUDIT", pattern=r"^\w+$")
    memory_limit: str = Field(
        default="1GB",
        pattern=r"^\d+(\.\d+)?\s?[KMGT]i?B$",
        description="DuckDB cap; spills past it",
    )


class LoaderConfig(_Strict):
    batch_size: int = Field(default=50_000, ge=1, description="Rows fetched per round trip")
    rows_per_file: int = Field(default=1_000_000, ge=1, description="Parquet file rollover")
    overlap_seconds: int = Field(default=600, ge=0, description="Watermark re-read window")
    compression: Literal["snappy", "zstd", "gzip", "none"] = "snappy"
    stage_dir: Path = Path("data/stage")
    keep_staged_files: bool = False
    retry: RetryConfig = RetryConfig()
    destination: DestinationConfig = DestinationConfig()
    tables: dict[str, TableConfig] = Field(default_factory=dict)


class ConfigError(ValueError):
    pass


def _read_yaml(path: Path) -> dict[str, object]:
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(data, dict):
        raise ConfigError(f"{path}: expected a mapping at top level")
    return data


def load_config(config_dir: Path) -> LoaderConfig:
    """Read `loader.yaml` and every `tables/*.yaml`; table name must match the file name."""
    tables: dict[str, TableConfig] = {}
    for path in sorted((config_dir / "tables").glob("*.yaml")):
        table = TableConfig.model_validate(_read_yaml(path))
        if table.name != path.stem:
            raise ConfigError(f"{path}: name {table.name!r} must match the file name")
        tables[table.name] = table
    settings = _read_yaml(config_dir / "loader.yaml")
    return LoaderConfig.model_validate({**settings, "tables": tables})
