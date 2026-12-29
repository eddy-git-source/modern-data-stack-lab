"""End to end without services: in-memory source -> Parquet -> local DuckDB."""

from datetime import timedelta
from pathlib import Path

import pyarrow as pa
import pytest

from datalab_loader.columns import Column, arrow_schema
from datalab_loader.config import LoadMode
from datalab_loader.destinations.base import LoadRequest
from datalab_loader.destinations.duckdb import DuckDBDestination
from datalab_loader.runner import CountMismatchError, Runner, extract_window
from datalab_loader.stage import ParquetStager
from loader_fakes import COLUMNS, T0, MemorySource, destination, loader_config, rows, table_config


def _runner(tmp_path: Path, source: MemorySource, **overrides: object) -> Runner:
    return Runner(loader_config(tmp_path, **overrides), source, destination(tmp_path))


def _query(tmp_path: Path, sql: str) -> list[tuple[object, ...]]:
    dest = destination(tmp_path)
    try:
        return dest._conn.execute(sql).fetchall()
    finally:
        dest.close()


def _run(tmp_path: Path, source: MemorySource, mode: LoadMode, **overrides: object) -> int:
    runner = _runner(tmp_path, source, **overrides)
    try:
        return runner.run(table_config(mode)).rows_written
    finally:
        runner._destination.close()


def test_window_rereads_the_overlap_before_the_last_watermark() -> None:
    window = extract_window(LoadMode.INCREMENTAL, T0, T0 + timedelta(hours=1), 600)
    assert window.lower == T0 - timedelta(seconds=600)
    assert window.upper == T0 + timedelta(hours=1)
    assert extract_window(LoadMode.FULL_REFRESH, T0, T0, 600).lower is None


def test_incremental_is_idempotent_and_appends_new_versions(tmp_path: Path) -> None:
    source = MemorySource(rows(5), clock=T0 + timedelta(minutes=1))
    assert _run(tmp_path, source, LoadMode.INCREMENTAL) == 5
    assert _run(tmp_path, source, LoadMode.INCREMENTAL) == 0  # overlap re-read, no duplicate
    source.rows[2] = {**source.rows[2], "label": "v2", "updated_at": T0 + timedelta(minutes=5)}
    source.clock = T0 + timedelta(minutes=10)
    assert _run(tmp_path, source, LoadMode.INCREMENTAL) == 1
    versions = _query(tmp_path, "select label from RAW.ITEMS where id = 2 order by updated_at")
    assert versions == [("v1",), ("v2",)]
    # Starts from the source clock of the previous run, minus the overlap.
    assert source.windows[-1].lower == T0 + timedelta(minutes=1, seconds=-600)


def test_rerun_with_a_lost_watermark_creates_no_duplicates(tmp_path: Path) -> None:
    """Crash after the load, before anything else: the next run re-reads everything."""
    source = MemorySource(rows(5), clock=T0 + timedelta(minutes=1))
    _run(tmp_path, source, LoadMode.INCREMENTAL)
    assert _run(tmp_path, source, LoadMode.INCREMENTAL, overlap_seconds=10**8) == 0
    assert _query(tmp_path, "select count(*) from RAW.ITEMS") == [(5,)]


def test_idle_table_is_not_reread_once_out_of_the_overlap(tmp_path: Path) -> None:
    source = MemorySource(rows(5), clock=T0 + timedelta(minutes=1))
    _run(tmp_path, source, LoadMode.MERGE)
    source.clock = T0 + timedelta(hours=1)
    _run(tmp_path, source, LoadMode.MERGE)
    source.clock = T0 + timedelta(hours=2)
    runner = _runner(tmp_path, source)
    try:
        result = runner.run(table_config(LoadMode.MERGE))
    finally:
        runner._destination.close()
    assert result.rows_extracted == 0
    assert source.windows[-1].lower == T0 + timedelta(hours=1, seconds=-600)


def test_lost_audit_falls_back_to_the_loaded_watermark(tmp_path: Path) -> None:
    source = MemorySource(rows(3), clock=T0 + timedelta(hours=1))
    _run(tmp_path, source, LoadMode.INCREMENTAL)
    dest = destination(tmp_path)
    dest._conn.execute("delete from AUDIT.load_runs")
    dest.close()
    assert _run(tmp_path, source, LoadMode.INCREMENTAL) == 0
    assert source.windows[-1].lower == T0 - timedelta(seconds=600)


def test_merge_keeps_one_row_per_key_and_skips_unchanged_rows(tmp_path: Path) -> None:
    source = MemorySource(rows(4), clock=T0 + timedelta(minutes=1))
    assert _run(tmp_path, source, LoadMode.MERGE) == 4
    assert _run(tmp_path, source, LoadMode.MERGE) == 0
    source.rows[1] = {**source.rows[1], "label": "moved", "updated_at": T0 + timedelta(minutes=5)}
    source.rows[9] = {**rows(1)[0], "id": 9, "updated_at": T0 + timedelta(minutes=5)}
    source.clock = T0 + timedelta(minutes=10)
    assert _run(tmp_path, source, LoadMode.MERGE) == 2
    assert _query(tmp_path, "select count(*), count(distinct id) from RAW.ITEMS") == [(5, 5)]
    assert _query(tmp_path, "select label from RAW.ITEMS where id = 1") == [("moved",)]


def test_full_refresh_replaces_the_content(tmp_path: Path) -> None:
    source = MemorySource(rows(5), clock=T0)
    _run(tmp_path, source, LoadMode.FULL_REFRESH)
    del source.rows[5]
    assert _run(tmp_path, source, LoadMode.FULL_REFRESH) == 4
    assert _query(tmp_path, "select count(*) from RAW.ITEMS") == [(4,)]
    source.rows.clear()
    assert _run(tmp_path, source, LoadMode.FULL_REFRESH) == 0
    assert _query(tmp_path, "select count(*) from RAW.ITEMS") == [(0,)]


def test_new_source_column_is_added_to_the_target(tmp_path: Path) -> None:
    source = MemorySource(rows(2), clock=T0)
    _run(tmp_path, source, LoadMode.INCREMENTAL)
    source.cols = [*COLUMNS, Column("channel", "text")]
    source.rows[3] = {**rows(1)[0], "id": 3, "channel": "mobile", "updated_at": T0}
    _run(tmp_path, source, LoadMode.INCREMENTAL)
    assert _query(tmp_path, "select id, channel from RAW.ITEMS order by id") == [
        (1, None),
        (2, None),
        (3, "mobile"),
    ]


def test_transient_source_errors_are_retried(tmp_path: Path) -> None:
    source = MemorySource(rows(3), clock=T0)
    source.failures_left = 2
    assert _run(tmp_path, source, LoadMode.INCREMENTAL) == 3
    assert len(source.windows) == 3


def test_count_mismatch_fails_the_run_and_is_audited(tmp_path: Path) -> None:
    source = MemorySource(rows(3), clock=T0)
    source.count = lambda table: 99  # type: ignore[method-assign]
    with pytest.raises(CountMismatchError):
        _run(tmp_path, source, LoadMode.FULL_REFRESH)
    audit = _query(tmp_path, "select status, message, rows_extracted from AUDIT.load_runs")
    assert audit == [("failed", "source has 99 keys, target has 3", 3)]


def test_audit_records_each_run_and_technical_columns_are_loaded(tmp_path: Path) -> None:
    source = MemorySource(rows(4), clock=T0)
    _run(tmp_path, source, LoadMode.INCREMENTAL)
    audit = _query(
        tmp_path,
        "select table_name, mode, status, rows_extracted, rows_written, files,"
        " source_count, target_count from AUDIT.load_runs",
    )
    assert audit == [("items", "incremental", "success", 4, 4, 2, 4, 4)]
    files = _query(tmp_path, "select distinct _source_file from RAW.ITEMS order by 1")
    assert files == [("part-00000.parquet",), ("part-00001.parquet",)]
    assert not (tmp_path / "stage" / "items").exists() or not any(
        (tmp_path / "stage" / "items").iterdir()
    )


def test_failed_load_leaves_the_target_untouched(tmp_path: Path) -> None:
    source = MemorySource(rows(2), clock=T0)
    _run(tmp_path, source, LoadMode.INCREMENTAL)
    dest = DuckDBDestination(tmp_path / "warehouse.duckdb")
    missing = LoadRequest(table_config(), LoadMode.FULL_REFRESH, "b", [tmp_path / "nope.parquet"])
    with pytest.raises(Exception, match=r"nope\.parquet"):
        dest.load(missing)
    dest.close()
    assert _query(tmp_path, "select count(*) from RAW.ITEMS") == [(2,)]


def test_duplicates_inside_one_batch_are_loaded_once(tmp_path: Path) -> None:
    """A re-sent Kafka message can sit in the same micro-batch as the original."""
    data = rows(3)
    batch = pa.RecordBatch.from_pylist([*data, data[1]], schema=arrow_schema(COLUMNS))
    with ParquetStager(
        tmp_path / "s", "b1", T0, arrow_schema(COLUMNS), rows_per_file=10, compression="snappy"
    ) as stager:
        stager.write(batch)
    dest = destination(tmp_path)
    request = LoadRequest(table_config(), LoadMode.INCREMENTAL, "b1", stager.result.files)
    assert dest.load(request) == 3
    assert dest.load(request) == 0
    dest.close()


def test_source_is_acknowledged_only_after_a_successful_run(tmp_path: Path) -> None:
    source = MemorySource(rows(2), clock=T0)
    _run(tmp_path, source, LoadMode.INCREMENTAL)
    assert source.acknowledged == 1
    source.count = lambda table: 99  # type: ignore[method-assign]
    with pytest.raises(CountMismatchError):
        _run(tmp_path, source, LoadMode.FULL_REFRESH)
    assert source.acknowledged == 1  # failed run: offsets would not be committed


def test_no_count_check_when_the_source_has_no_count(tmp_path: Path) -> None:
    source = MemorySource(rows(2), clock=T0)
    source.count = lambda table: None  # type: ignore[method-assign]
    assert _run(tmp_path, source, LoadMode.FULL_REFRESH) == 2
    audit = _query(tmp_path, "select source_count, target_count from AUDIT.load_runs")
    assert audit == [(None, 2)]
