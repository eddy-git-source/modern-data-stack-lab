"""Destination interface: what the runner needs from any warehouse (DuckDB now, Snowflake next)."""

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Protocol

from datalab_loader.config import LoadMode, TableConfig


@dataclass(frozen=True)
class LoadRequest:
    table: TableConfig
    mode: LoadMode
    batch_id: str
    files: list[Path]


@dataclass(frozen=True)
class RunRecord:
    """One row of the load audit table."""

    batch_id: str
    table_name: str
    mode: str
    status: str  # success | failed
    started_at: datetime
    finished_at: datetime
    watermark_from: datetime | None = None  # extraction window, exclusive
    watermark_to: datetime | None = None  # extraction window, inclusive: the source clock
    rows_extracted: int = 0
    rows_written: int = 0
    files: int = 0
    source_count: int | None = None
    target_count: int | None = None
    message: str | None = None


class Destination(Protocol):
    transient_errors: tuple[type[BaseException], ...]

    def loaded_until(self, table: TableConfig) -> datetime | None:
        """Upper bound (source clock) of the last successful run, from the audit table."""
        ...

    def max_watermark(self, table: TableConfig) -> datetime | None:
        """Highest watermark already loaded (None: table missing or empty)."""
        ...

    def load(self, request: LoadRequest) -> int:
        """Load the staged files atomically; return the number of rows written."""
        ...

    def target_count(self, table: TableConfig) -> int:
        """Distinct primary keys in the target."""
        ...

    def record_run(self, record: RunRecord) -> None: ...

    def close(self) -> None: ...
