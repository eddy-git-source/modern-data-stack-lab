"""Source interface: what the runner needs from any source system."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

import pyarrow as pa

from datalab_loader.columns import Column
from datalab_loader.config import TableConfig


@dataclass(frozen=True)
class ExtractWindow:
    """Watermark bounds in UTC (naive): lower exclusive, upper inclusive; None = unbounded."""

    lower: datetime | None = None
    upper: datetime | None = None


class Source(Protocol):
    transient_errors: tuple[type[BaseException], ...]

    def columns(self, table: TableConfig) -> list[Column]: ...

    def now(self) -> datetime:
        """Source clock, UTC naive: the upper watermark bound of a run."""
        ...

    def count(self, table: TableConfig) -> int | None:
        """Rows at the source now, for the count check; None when it has no meaning."""
        ...

    def read_batches(
        self, table: TableConfig, columns: list[Column], window: ExtractWindow, batch_size: int
    ) -> Iterator[pa.RecordBatch]: ...

    def acknowledge(self, table: TableConfig) -> None:
        """Called after a successful load (Kafka: commit offsets); no-op for most sources."""
        ...

    def close(self) -> None: ...
