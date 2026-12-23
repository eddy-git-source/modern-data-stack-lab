"""PostgreSQL access: connection from environment variables, COPY, SQL resources."""

import os
from collections.abc import Iterable, Sequence
from importlib.resources import files

import psycopg
from psycopg import sql

Connection = psycopg.Connection[tuple[object, ...]]


def connection_kwargs(dbname: str | None = None) -> dict[str, str]:
    password = os.environ.get("POSTGRES_PASSWORD")
    if password is None:
        raise RuntimeError("POSTGRES_PASSWORD is not set: run `just env-init` (creates .env)")
    return {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": os.environ.get("POSTGRES_PORT", "5432"),
        "dbname": dbname or os.environ.get("POSTGRES_DB", "bank"),
        "user": os.environ.get("POSTGRES_USER", "bank"),
        "password": password,
        "application_name": "datalab-datagen",
    }


def connect(dbname: str | None = None) -> Connection:
    return psycopg.connect(**connection_kwargs(dbname))  # type: ignore[arg-type]


def read_sql(*parts: str) -> str:
    return files("datalab_datagen").joinpath("sql", *parts).read_text(encoding="utf-8")


def table_exists(conn: Connection, qualified_name: str) -> bool:
    row = conn.execute("select to_regclass(%s) is not null", (qualified_name,)).fetchone()
    return bool(row and row[0])


def copy_rows(
    conn: Connection, table: str, columns: Sequence[str], rows: Iterable[Sequence[object]]
) -> int:
    schema, name = table.split(".")
    statement = sql.SQL("copy {}.{} ({}) from stdin").format(
        sql.Identifier(schema),
        sql.Identifier(name),
        sql.SQL(", ").join(sql.Identifier(c) for c in columns),
    )
    count = 0
    with conn.cursor() as cur, cur.copy(statement) as copy:
        for row in rows:
            copy.write_row(row)
            count += 1
    return count
