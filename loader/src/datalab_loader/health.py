"""Pipeline health checks (`loader health`), run by Airflow after each load and on a schedule.

Each check returns findings; any finding with `ok=False` makes the command exit with code 1,
which fails the Airflow task. The checks read what the loader already records:
- the audit table: the last run of every table succeeded (a count mismatch is a failed run);
- freshness: the last successful run of every table is recent enough;
- Kafka: the consumer lag of every Kafka table stays under a threshold.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta

from datalab_loader.config import TableConfig


@dataclass(frozen=True)
class TableRuns:
    """Summary of a table's audit rows."""

    last_status: str
    last_message: str | None
    last_success: datetime | None  # finished_at of the latest successful run (UTC, naive)


@dataclass(frozen=True)
class Finding:
    check: str
    table: str
    ok: bool
    detail: str


def check_last_runs(
    tables: Mapping[str, TableConfig], runs: Mapping[str, TableRuns]
) -> list[Finding]:
    """The latest run of every configured table succeeded."""
    findings = []
    for name in sorted(tables):
        summary = runs.get(name)
        if summary is None:
            findings.append(Finding("last_run", name, False, "never loaded"))
        elif summary.last_status != "success":
            reason = summary.last_message or "no message"
            findings.append(Finding("last_run", name, False, f"{summary.last_status}: {reason}"))
        else:
            findings.append(Finding("last_run", name, True, "success"))
    return findings


def check_freshness(
    tables: Mapping[str, TableConfig],
    runs: Mapping[str, TableRuns],
    now: datetime,
    max_age: timedelta,
) -> list[Finding]:
    """Every configured table had a successful run within `max_age`."""
    findings = []
    for name in sorted(tables):
        summary = runs.get(name)
        last = summary.last_success if summary else None
        if last is None:
            findings.append(Finding("freshness", name, False, "no successful load"))
            continue
        age = now - last
        detail = f"last success {_hours(age)} h ago (max {_hours(max_age)} h)"
        findings.append(Finding("freshness", name, age <= max_age, detail))
    return findings


def check_kafka_lag(table: str, lag: Mapping[int, int], max_lag: int) -> Finding:
    """Messages published but not yet loaded, summed over partitions."""
    total = sum(lag.values())
    per_partition = ", ".join(f"p{p}={n}" for p, n in sorted(lag.items()))
    return Finding(
        "kafka_lag", table, total <= max_lag, f"{total} (max {max_lag}; {per_partition})"
    )


def _hours(delta: timedelta) -> str:
    return f"{delta.total_seconds() / 3600:.1f}"
