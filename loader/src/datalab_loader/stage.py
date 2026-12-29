"""Local Parquet staging: one directory per batch, file rollover, technical columns added."""

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from types import TracebackType
from typing import Self

import pyarrow as pa
import pyarrow.parquet as pq

from datalab_loader.columns import LOADED_AT, TECHNICAL_FIELDS


@dataclass
class StagedBatch:
    batch_id: str
    files: list[Path] = field(default_factory=list)
    rows: int = 0


class ParquetStager:
    """Writes record batches to `<stage_dir>/<table>/<batch_id>/part-NNNNN.parquet`."""

    def __init__(
        self,
        directory: Path,
        batch_id: str,
        loaded_at: datetime,
        schema: pa.Schema,
        *,
        rows_per_file: int,
        compression: str,
    ) -> None:
        self._dir = directory
        self._loaded_at = loaded_at
        self._schema = pa.schema([*schema, *TECHNICAL_FIELDS])
        self._rows_per_file = rows_per_file
        self._compression = compression
        self._writer: pq.ParquetWriter | None = None
        self._rows_in_file = 0
        self.result = StagedBatch(batch_id)

    def __enter__(self) -> Self:
        self._dir.mkdir(parents=True, exist_ok=True)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is None and not self.result.files:
            # An empty batch still yields one (empty) file: it carries the schema, and a
            # full refresh of an empty source must empty the target.
            self._open_file()
        self._close_file()

    def write(self, batch: pa.RecordBatch) -> None:
        offset = 0
        while offset < batch.num_rows:
            if self._writer is None or self._rows_in_file >= self._rows_per_file:
                self._open_file()
            take = min(batch.num_rows - offset, self._rows_per_file - self._rows_in_file)
            self._write_slice(batch.slice(offset, take))
            offset += take

    def _open_file(self) -> None:
        self._close_file()
        path = self._dir / f"part-{len(self.result.files):05d}.parquet"
        self._writer = pq.ParquetWriter(path, self._schema, compression=self._compression)
        self.result.files.append(path)
        self._rows_in_file = 0

    def _write_slice(self, part: pa.RecordBatch) -> None:
        assert self._writer is not None  # noqa: S101 - set by _open_file just before
        n = part.num_rows
        current = self.result.files[-1].name
        arrays = [
            *part.columns,
            pa.array([self._loaded_at] * n, type=self._schema.field(LOADED_AT).type),
            pa.array([self.result.batch_id] * n, type=pa.string()),
            pa.array([current] * n, type=pa.string()),
        ]
        self._writer.write_batch(pa.RecordBatch.from_arrays(arrays, schema=self._schema))
        self._rows_in_file += n
        self.result.rows += n

    def _close_file(self) -> None:
        if self._writer is not None:
            self._writer.close()
            self._writer = None
