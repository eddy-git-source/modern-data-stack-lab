"""One table, one run: extract -> stage (Parquet) -> load -> check counts -> audit."""

import logging
import shutil
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from datalab_loader.columns import arrow_schema
from datalab_loader.config import LoaderConfig, LoadMode, TableConfig
from datalab_loader.destinations.base import Destination, LoadRequest, RunRecord
from datalab_loader.retry import retry
from datalab_loader.sources.base import ExtractWindow, Source
from datalab_loader.stage import ParquetStager, StagedBatch

log = logging.getLogger(__name__)


class CountMismatchError(RuntimeError):
    pass


@dataclass(frozen=True)
class RunResult:
    batch_id: str
    rows_extracted: int
    rows_written: int
    source_count: int | None
    target_count: int


def utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def new_batch_id(table: str, at: datetime) -> str:
    return f"{table}-{at:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"


def extract_window(
    mode: LoadMode, loaded: datetime | None, upper: datetime, overlap_seconds: int
) -> ExtractWindow:
    """Full refresh reads everything; other modes start `overlap_seconds` before the source
    clock of the last successful run, to catch rows committed late with an older
    `updated_at` (ADR 0005)."""
    if mode is LoadMode.FULL_REFRESH:
        return ExtractWindow(None, upper)
    lower = None if loaded is None else loaded - timedelta(seconds=overlap_seconds)
    return ExtractWindow(lower, upper)


def check_counts(mode: LoadMode, source_count: int | None, target_count: int) -> None:
    """Full refresh: exact match. Incremental / merge: RAW keeps keys deleted at the source,
    so it may hold more keys, never fewer. No source count (Kafka): no check."""
    if source_count is None:
        return
    ok = (
        target_count == source_count
        if mode is LoadMode.FULL_REFRESH
        else target_count >= source_count
    )
    if not ok:
        raise CountMismatchError(f"source has {source_count} keys, target has {target_count}")


class Runner:
    def __init__(self, config: LoaderConfig, source: Source, destination: Destination) -> None:
        self._config = config
        self._source = source
        self._destination = destination

    def run(self, table: TableConfig, mode: LoadMode | None = None) -> RunResult:
        mode = mode or table.mode
        if not table.supports(mode):
            raise ValueError(f"{table.name}: mode {mode} needs a watermark_column")
        started = utcnow()
        batch_id = new_batch_id(table.name, started)
        fields = {"table": table.name, "mode": str(mode), "batch_id": batch_id}
        log.info("run started", extra={"fields": fields})
        window = ExtractWindow()
        staged = StagedBatch(batch_id)
        written = 0
        try:
            loaded = None if mode is LoadMode.FULL_REFRESH else self._loaded_until(table)
            window = extract_window(mode, loaded, self._source.now(), self._config.overlap_seconds)
            staged = self._with_retry(
                lambda: self._extract(table, window, batch_id, started),
                self._source.transient_errors,
                "extract",
            )
            request = LoadRequest(table, mode, batch_id, staged.files)
            written = self._with_retry(
                lambda: self._destination.load(request), self._destination.transient_errors, "load"
            )
            source_count = self._source.count(table)
            target_count = self._destination.target_count(table)
            check_counts(mode, source_count, target_count)
            self._source.acknowledge(table)  # e.g. commit Kafka offsets, only now
        except Exception as exc:
            self._record(
                table, mode, batch_id, started, window, staged, written, "failed", str(exc)
            )
            log.exception("run failed", extra={"fields": fields})
            raise
        finally:
            self._cleanup(staged)
        self._record(
            table, mode, batch_id, started, window, staged, written, "success", None,
            source_count, target_count,
        )  # fmt: skip
        log.info(
            "run succeeded",
            extra={
                "fields": {
                    **fields,
                    "rows_extracted": staged.rows,
                    "rows_written": written,
                    "files": len(staged.files),
                    "source_count": source_count,
                    "target_count": target_count,
                    "seconds": round((utcnow() - started).total_seconds(), 3),
                }
            },
        )
        return RunResult(batch_id, staged.rows, written, source_count, target_count)

    def _loaded_until(self, table: TableConfig) -> datetime | None:
        """Source clock of the last successful run; if the audit is lost, the highest loaded
        watermark (older, so more is re-read: still safe, the load is idempotent)."""
        return self._destination.loaded_until(table) or self._destination.max_watermark(table)

    def _extract(
        self, table: TableConfig, window: ExtractWindow, batch_id: str, started: datetime
    ) -> StagedBatch:
        directory = self._config.stage_dir / table.name / batch_id
        shutil.rmtree(directory, ignore_errors=True)  # a retried extraction starts afresh
        columns = self._source.columns(table)
        stager = ParquetStager(
            directory,
            batch_id,
            started,
            arrow_schema(columns),
            rows_per_file=self._config.rows_per_file,
            compression=self._config.compression,
        )
        with stager:
            for batch in self._source.read_batches(table, columns, window, self._config.batch_size):
                stager.write(batch)
        return stager.result

    def _with_retry[T](
        self, fn: Callable[[], T], errors: tuple[type[BaseException], ...], what: str
    ) -> T:
        policy = self._config.retry
        return retry(
            fn,
            attempts=policy.attempts,
            base_delay=policy.base_delay_seconds,
            retry_on=errors,
            what=what,
        )

    def _record(
        self,
        table: TableConfig,
        mode: LoadMode,
        batch_id: str,
        started: datetime,
        window: ExtractWindow,
        staged: StagedBatch,
        written: int,
        status: str,
        message: str | None,
        source_count: int | None = None,
        target_count: int | None = None,
    ) -> None:
        self._destination.record_run(
            RunRecord(
                batch_id=batch_id,
                table_name=table.name,
                mode=str(mode),
                status=status,
                started_at=started,
                finished_at=utcnow(),
                watermark_from=window.lower,
                watermark_to=window.upper,
                rows_extracted=staged.rows,
                rows_written=written,
                files=len(staged.files),
                source_count=source_count,
                target_count=target_count,
                message=message,
            )
        )

    def _cleanup(self, staged: StagedBatch) -> None:
        if self._config.keep_staged_files or not staged.files:
            return
        shutil.rmtree(staged.files[0].parent, ignore_errors=True)
