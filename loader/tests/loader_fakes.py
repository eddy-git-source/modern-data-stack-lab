"""Test doubles shared by the unit tests: an in-memory source and a config factory."""

from collections.abc import Iterator
from datetime import datetime
from pathlib import Path

import pyarrow as pa

from datalab_loader.columns import Column, arrow_schema
from datalab_loader.config import LoaderConfig, LoadMode, RetryConfig, TableConfig
from datalab_loader.destinations.duckdb import DuckDBDestination
from datalab_loader.sources.base import ExtractWindow

T0 = datetime(2025, 1, 1, 12, 0, 0)

COLUMNS = [
    Column("id", "bigint"),
    Column("amount", "numeric", 18, 2),
    Column("label", "text"),
    Column("updated_at", "timestamp with time zone"),
]

Row = dict[str, object]


class FlakyError(ConnectionError):
    pass


class MemorySource:
    """Rows kept in a dict keyed by id; mimics the watermark filter of the SQL source."""

    transient_errors: tuple[type[BaseException], ...] = (FlakyError,)

    def __init__(self, rows: list[Row], clock: datetime, columns: list[Column] | None = None):
        self.rows = {int(str(r["id"])): r for r in rows}
        self.clock = clock
        self.cols = list(columns or COLUMNS)
        self.failures_left = 0
        self.windows: list[ExtractWindow] = []
        self.acknowledged = 0

    def columns(self, table: TableConfig) -> list[Column]:
        return self.cols

    def now(self) -> datetime:
        return self.clock

    def count(self, table: TableConfig) -> int | None:
        return len(self.rows)

    def read_batches(
        self, table: TableConfig, columns: list[Column], window: ExtractWindow, batch_size: int
    ) -> Iterator[pa.RecordBatch]:
        self.windows.append(window)
        if self.failures_left:
            self.failures_left -= 1
            raise FlakyError("connection reset")
        wm = table.watermark_column
        selected = [
            r
            for r in self.rows.values()
            if wm is None
            or (
                (window.lower is None or _ts(r[wm]) > window.lower)
                and (window.upper is None or _ts(r[wm]) <= window.upper)
            )
        ]
        schema = arrow_schema(columns)
        for start in range(0, len(selected), batch_size):
            chunk = selected[start : start + batch_size]
            yield pa.RecordBatch.from_pylist(
                [{c.name: r.get(c.name) for c in columns} for r in chunk], schema=schema
            )

    def acknowledge(self, table: TableConfig) -> None:
        self.acknowledged += 1

    def close(self) -> None:
        pass


def _ts(value: object) -> datetime:
    assert isinstance(value, datetime)
    return value


def table_config(mode: LoadMode = LoadMode.INCREMENTAL) -> TableConfig:
    return TableConfig(
        name="items",
        source="bank.items",
        target="ITEMS",
        primary_key=("id",),
        mode=mode,
        watermark_column="updated_at",
    )


def loader_config(tmp_path: Path, **overrides: object) -> LoaderConfig:
    settings: dict[str, object] = {
        "stage_dir": tmp_path / "stage",
        "batch_size": 2,
        "rows_per_file": 3,
        "overlap_seconds": 600,
        "retry": RetryConfig(attempts=3, base_delay_seconds=0),
        **overrides,
    }
    return LoaderConfig.model_validate(settings)


def destination(tmp_path: Path) -> DuckDBDestination:
    return DuckDBDestination(tmp_path / "warehouse.duckdb")


def rows(n: int, at: datetime = T0, label: str = "v1") -> list[Row]:
    return [{"id": i, "amount": None, "label": label, "updated_at": at} for i in range(1, n + 1)]
