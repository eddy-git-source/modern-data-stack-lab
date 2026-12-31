"""Local DuckDB destination: a Snowflake stand-in with the same load semantics (ADR 0007).

Every load runs in one transaction: staged Parquet files -> temp table -> schema evolution
-> full refresh, incremental insert or merge. A failure leaves the target untouched.
"""

from datetime import datetime
from pathlib import Path

import duckdb

from datalab_loader.config import LoadMode, TableConfig
from datalab_loader.destinations.base import LoadRequest, RunRecord
from datalab_loader.health import TableRuns

_STAGING = "_staging"

_AUDIT_DDL = """
create table if not exists {audit}.load_runs (
    batch_id varchar primary key,
    table_name varchar not null,
    mode varchar not null,
    status varchar not null,
    started_at timestamp not null,
    finished_at timestamp not null,
    watermark_from timestamp,
    watermark_to timestamp,
    rows_extracted bigint not null,
    rows_written bigint not null,
    files integer not null,
    source_count bigint,
    target_count bigint,
    message varchar
)
"""


def q(identifier: str) -> str:
    """Quote an identifier (DuckDB identifiers stay case-insensitive when quoted)."""
    return '"' + identifier.replace('"', '""') + '"'


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class DuckDBDestination:
    transient_errors: tuple[type[BaseException], ...] = (duckdb.IOException,)

    def __init__(
        self,
        path: Path,
        raw_schema: str = "RAW",
        audit_schema: str = "AUDIT",
        memory_limit: str = "1GB",
    ) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        # Without a cap DuckDB may use 80 % of RAM; past the cap it spills next to the file.
        self._conn = duckdb.connect(str(path), config={"memory_limit": memory_limit})
        self._raw = q(raw_schema)
        self._audit = q(audit_schema)
        for schema in (self._raw, self._audit):
            self._conn.execute(f"create schema if not exists {schema}")
        self._conn.execute(_AUDIT_DDL.format(audit=self._audit))

    # --- reads ------------------------------------------------------------------------------

    def _target(self, table: TableConfig) -> str:
        return f"{self._raw}.{q(table.target)}"

    def _exists(self, table: TableConfig) -> bool:
        row = self._conn.execute(
            "select count(*) from information_schema.tables"
            " where lower(table_schema) = lower(?) and lower(table_name) = lower(?)",
            [self._raw.strip('"'), table.target],
        ).fetchone()
        return bool(row and row[0])

    def columns(self, table: TableConfig) -> list[str]:
        if not self._exists(table):
            return []
        rows = self._conn.execute(f"describe {self._target(table)}").fetchall()
        return [str(r[0]) for r in rows]

    def loaded_until(self, table: TableConfig) -> datetime | None:
        row = self._conn.execute(
            f"select max(watermark_to) from {self._audit}.load_runs"
            " where table_name = ? and status = 'success'",
            [table.name],
        ).fetchone()
        value = row[0] if row else None
        return value if isinstance(value, datetime) else None

    def max_watermark(self, table: TableConfig) -> datetime | None:
        if table.watermark_column is None or not self._exists(table):
            return None
        row = self._conn.execute(
            f"select max({q(table.watermark_column)}) from {self._target(table)}"
        ).fetchone()
        value = row[0] if row else None
        return value if isinstance(value, datetime) else None

    def target_count(self, table: TableConfig) -> int:
        if not self._exists(table):
            return 0
        keys = ", ".join(q(k) for k in table.primary_key)
        row = self._conn.execute(
            f"select count(*) from (select distinct {keys} from {self._target(table)})"
        ).fetchone()
        return int(row[0]) if row else 0

    # --- load -------------------------------------------------------------------------------

    def load(self, request: LoadRequest) -> int:
        files = ", ".join(_lit(p.as_posix()) for p in request.files)
        self._conn.execute("begin transaction")
        try:
            self._conn.execute(
                f"create or replace temp table {_STAGING} as select * from read_parquet([{files}])"
            )
            self._ensure_target(request.table)
            written = self._apply(request)
            self._conn.execute(f"drop table {_STAGING}")
            self._conn.execute("commit")
        except BaseException:
            self._conn.execute("rollback")
            raise
        return written

    def _ensure_target(self, table: TableConfig) -> None:
        """Create the target on first load; add columns that appeared at the source."""
        target = self._target(table)
        self._conn.execute(f"create table if not exists {target} as from {_STAGING} limit 0")
        existing = {c.lower() for c in self.columns(table)}
        for name, column_type, *_ in self._conn.execute(f"describe {_STAGING}").fetchall():
            if str(name).lower() not in existing:
                self._conn.execute(f"alter table {target} add column {q(str(name))} {column_type}")

    def _apply(self, request: LoadRequest) -> int:
        table, target = request.table, self._target(request.table)
        if request.mode is LoadMode.FULL_REFRESH:
            self._conn.execute(f"delete from {target}")
            return self._count(f"insert into {target} by name from {_STAGING}")
        if request.mode is LoadMode.INCREMENTAL:
            return self._count(_incremental_sql(table, target))
        return self._count(_merge_sql(table, target, self._staging_columns()))

    def _staging_columns(self) -> list[str]:
        return [str(r[0]) for r in self._conn.execute(f"describe {_STAGING}").fetchall()]

    def _count(self, statement: str) -> int:
        row = self._conn.execute(statement).fetchone()
        return int(row[0]) if row else 0

    # --- audit ------------------------------------------------------------------------------

    def record_run(self, record: RunRecord) -> None:
        values = [
            record.batch_id,
            record.table_name,
            record.mode,
            record.status,
            record.started_at,
            record.finished_at,
            record.watermark_from,
            record.watermark_to,
            record.rows_extracted,
            record.rows_written,
            record.files,
            record.source_count,
            record.target_count,
            record.message,
        ]
        placeholders = ", ".join("?" for _ in values)
        self._conn.execute(
            f"insert or replace into {self._audit}.load_runs values ({placeholders})", values
        )

    def table_runs(self) -> dict[str, TableRuns]:
        """Per table: status and message of the latest run, end of the latest success."""
        rows = self._conn.execute(
            "select table_name, arg_max(status, started_at), arg_max(message, started_at),"
            " max(finished_at) filter (where status = 'success')"
            f" from {self._audit}.load_runs group by table_name"
        ).fetchall()
        return {
            name: TableRuns(status, message, success) for name, status, message, success in rows
        }

    def runs(self, limit: int = 20) -> list[tuple[object, ...]]:
        return self._conn.execute(
            "select table_name, mode, status, started_at, rows_extracted, rows_written,"
            f" source_count, target_count, message from {self._audit}.load_runs"
            " order by started_at desc limit ?",
            [limit],
        ).fetchall()

    def close(self) -> None:
        self._conn.close()


def _key_match(table: TableConfig, left: str, right: str) -> str:
    return " and ".join(f"{left}.{q(k)} = {right}.{q(k)}" for k in table.primary_key)


def _incremental_sql(table: TableConfig, target: str) -> str:
    """Append new versions only: a (key, watermark) pair already in RAW, or already seen in the
    same batch (a re-sent Kafka message), is skipped.

    This makes reruns and the overlap re-read idempotent (ADR 0006: RAW keeps versions).
    """
    if table.watermark_column is None:
        raise ValueError(f"{table.name}: incremental mode requires watermark_column")
    wm = q(table.watermark_column)
    keys = ", ".join(q(k) for k in table.primary_key)
    batch = f"(from {_STAGING} qualify row_number() over (partition by {keys}, {wm}) = 1)"
    return (
        f"insert into {target} by name select s.* from {batch} s where not exists ("
        f"select 1 from {target} t where {_key_match(table, 't', 's')}"
        f" and t.{wm} is not distinct from s.{wm})"
    )


def _merge_sql(table: TableConfig, target: str, columns: list[str]) -> str:
    """One row per key: update changed rows, insert new ones; unchanged rows are not touched."""
    keys = ", ".join(q(k) for k in table.primary_key)
    source = f"(from {_STAGING} qualify row_number() over (partition by {keys}"
    changed = ""
    if table.watermark_column is not None:
        wm = q(table.watermark_column)
        source += f" order by {wm} desc"
        changed = f" and s.{wm} is distinct from t.{wm}"
    source += ") = 1)"
    assignments = ", ".join(f"{q(c)} = s.{q(c)}" for c in columns)
    return (
        f"merge into {target} t using {source} s on {_key_match(table, 't', 's')}"
        f" when matched{changed} then update set {assignments}"
        " when not matched then insert by name"
    )
