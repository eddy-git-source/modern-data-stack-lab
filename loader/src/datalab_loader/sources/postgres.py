"""PostgreSQL source: server-side cursor, fixed-size batches, bounded memory."""

import os
import uuid
from collections.abc import Iterator
from datetime import datetime

import psycopg
import pyarrow as pa
from psycopg import sql

from datalab_loader.columns import Column, arrow_schema
from datalab_loader.config import TableConfig
from datalab_loader.sources.base import ExtractWindow

Connection = psycopg.Connection[tuple[object, ...]]


def connection_kwargs() -> dict[str, str]:
    password = os.environ.get("POSTGRES_PASSWORD")
    if password is None:
        raise RuntimeError("POSTGRES_PASSWORD is not set: run `just env-init` (creates .env)")
    return {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": os.environ.get("POSTGRES_PORT", "5432"),
        "dbname": os.environ.get("POSTGRES_DB", "bank"),
        "user": os.environ.get("POSTGRES_USER", "bank"),
        "password": password,
        "application_name": "datalab-loader",
    }


def build_select(table: TableConfig, columns: list[Column], window: ExtractWindow) -> sql.Composed:
    """SELECT list with UTC / text casts, filtered on the watermark window when bounded."""
    items: list[sql.Composable] = []
    for col in columns:
        ident = sql.Identifier(col.name)
        if col.needs_utc_cast:
            items.append(sql.SQL("({} at time zone 'UTC') as {}").format(ident, ident))
        elif col.needs_text_cast:
            items.append(sql.SQL("{}::text as {}").format(ident, ident))
        else:
            items.append(ident)
    query = sql.SQL("select {} from {}.{}").format(
        sql.SQL(", ").join(items),
        sql.Identifier(table.source_schema),
        sql.Identifier(table.source_table),
    )
    conditions = []
    if table.watermark_column is not None:
        wm = sql.Identifier(table.watermark_column)
        if window.lower is not None:
            conditions.append(sql.SQL("{} > {}").format(wm, sql.Literal(window.lower)))
        if window.upper is not None:
            conditions.append(sql.SQL("{} <= {}").format(wm, sql.Literal(window.upper)))
    if conditions:
        query = sql.SQL("{} where {}").format(query, sql.SQL(" and ").join(conditions))
    return query


class PostgresSource:
    transient_errors: tuple[type[BaseException], ...] = (psycopg.OperationalError,)

    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        # Naive datetimes exchanged with the source are UTC.
        conn.execute("set time zone 'UTC'")
        conn.commit()

    @classmethod
    def from_env(cls) -> "PostgresSource":
        return cls(psycopg.connect(**connection_kwargs()))  # type: ignore[arg-type]

    def columns(self, table: TableConfig) -> list[Column]:
        rows = self._conn.execute(
            "select column_name, data_type, numeric_precision, numeric_scale"
            " from information_schema.columns where table_schema = %s and table_name = %s"
            " order by ordinal_position",
            (table.source_schema, table.source_table),
        ).fetchall()
        self._conn.commit()
        if not rows:
            raise LookupError(f"source table {table.source} not found")
        return [Column(str(n), str(t), _int_or_none(p), _int_or_none(s)) for n, t, p, s in rows]

    def now(self) -> datetime:
        row = self._conn.execute("select (now() at time zone 'UTC')").fetchone()
        self._conn.commit()
        if row is None or not isinstance(row[0], datetime):
            raise RuntimeError("could not read the source clock")
        return row[0]

    def count(self, table: TableConfig) -> int | None:
        query = sql.SQL("select count(*) from {}.{}").format(
            sql.Identifier(table.source_schema), sql.Identifier(table.source_table)
        )
        row = self._conn.execute(query).fetchone()
        self._conn.commit()
        return int(str(row[0])) if row else 0

    def read_batches(
        self, table: TableConfig, columns: list[Column], window: ExtractWindow, batch_size: int
    ) -> Iterator[pa.RecordBatch]:
        schema = arrow_schema(columns)
        query = build_select(table, columns, window)
        # A named cursor streams rows from the server: memory stays at one batch.
        with self._conn.transaction(), self._conn.cursor(name=f"extract_{uuid.uuid4().hex}") as cur:
            cur.itersize = batch_size
            cur.execute(query)
            while rows := cur.fetchmany(batch_size):
                yield _to_record_batch(rows, schema)

    def acknowledge(self, table: TableConfig) -> None:
        """Nothing to confirm: the audit table records how far the load went."""

    def close(self) -> None:
        self._conn.close()


def _to_record_batch(rows: list[tuple[object, ...]], schema: pa.Schema) -> pa.RecordBatch:
    columns = list(zip(*rows, strict=True))
    arrays = [
        pa.array(values, type=field.type) for values, field in zip(columns, schema, strict=True)
    ]
    return pa.RecordBatch.from_arrays(arrays, schema=schema)


def _int_or_none(value: object) -> int | None:
    return None if value is None else int(str(value))
