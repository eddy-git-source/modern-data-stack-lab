"""Health checks: pure functions over audit summaries, and the audit query behind them."""

from datetime import datetime, timedelta
from pathlib import Path

from datalab_loader.config import TableConfig
from datalab_loader.destinations.base import RunRecord
from datalab_loader.health import TableRuns, check_freshness, check_kafka_lag, check_last_runs
from loader_fakes import T0, destination, table_config

NOW = T0 + timedelta(hours=30)


def _tables(*names: str) -> dict[str, TableConfig]:
    return {n: table_config().model_copy(update={"name": n}) for n in names}


def test_last_run_fails_when_never_loaded_or_failed() -> None:
    runs = {
        "a": TableRuns("success", None, T0),
        "b": TableRuns("failed", "count mismatch: source 10, target 9", T0),
    }
    findings = {f.table: f for f in check_last_runs(_tables("a", "b", "c"), runs)}
    assert findings["a"].ok
    assert not findings["b"].ok and "count mismatch" in findings["b"].detail
    assert not findings["c"].ok and findings["c"].detail == "never loaded"


def test_freshness_uses_the_latest_success_even_after_a_failure() -> None:
    runs = {
        "fresh": TableRuns("failed", "boom", NOW - timedelta(hours=2)),
        "stale": TableRuns("success", None, NOW - timedelta(hours=27)),
        "never": TableRuns("failed", "boom", None),
    }
    findings = {f.table: f for f in check_freshness(_tables(*runs), runs, NOW, timedelta(hours=26))}
    assert findings["fresh"].ok
    assert not findings["stale"].ok and "27.0 h ago" in findings["stale"].detail
    assert not findings["never"].ok


def test_kafka_lag_is_summed_over_partitions() -> None:
    assert check_kafka_lag("t", {0: 10, 1: 0, 2: 5}, max_lag=15).ok
    finding = check_kafka_lag("t", {0: 10, 1: 6}, max_lag=15)
    assert not finding.ok and finding.detail == "16 (max 15; p0=10, p1=6)"


def _record(table: str, status: str, started: datetime, message: str | None = None) -> RunRecord:
    return RunRecord(
        batch_id=f"{table}-{started:%H%M}",
        table_name=table,
        mode="incremental",
        status=status,
        started_at=started,
        finished_at=started + timedelta(minutes=1),
        message=message,
    )


def test_table_runs_summarises_the_audit_table(tmp_path: Path) -> None:
    dest = destination(tmp_path)
    try:
        dest.record_run(_record("items", "success", T0))
        dest.record_run(_record("items", "failed", T0 + timedelta(hours=1), "boom"))
        dest.record_run(_record("other", "success", T0 + timedelta(hours=2)))
        runs = dest.table_runs()
    finally:
        dest.close()
    assert runs["items"] == TableRuns("failed", "boom", T0 + timedelta(minutes=1))
    assert runs["other"] == TableRuns("success", None, T0 + timedelta(hours=2, minutes=1))
