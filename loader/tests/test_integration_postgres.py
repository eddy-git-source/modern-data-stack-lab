"""Loader against a real PostgreSQL seeded by datagen (profile T), into a temporary DuckDB.

Runs in a dedicated `loader_test` database: the development source is never touched.
"""

from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from datalab_datagen import db
from datalab_datagen.migrations import apply_pending
from datalab_datagen.mutate import mutate
from datalab_datagen.profiles import PROFILES
from datalab_datagen.seed import seed
from datalab_loader.config import LoaderConfig, LoadMode, TableConfig, load_config
from datalab_loader.destinations.duckdb import DuckDBDestination
from datalab_loader.runner import Runner
from datalab_loader.sources.postgres import PostgresSource

pytestmark = pytest.mark.integration

TEST_DB = "loader_test"
REPO_CONFIG = Path(__file__).parents[1] / "config"
TECHNICAL = ["_loaded_at", "_batch_id", "_source_file"]


@pytest.fixture(scope="module")
def source_conn() -> Iterator[db.Connection]:
    with psycopg.connect(**db.connection_kwargs(), autocommit=True) as admin:  # type: ignore[arg-type]
        if not admin.execute("select 1 from pg_database where datname = %s", (TEST_DB,)).fetchone():
            admin.execute(sql.SQL("create database {}").format(sql.Identifier(TEST_DB)))
    with db.connect(TEST_DB) as connection:
        seed(connection, PROFILES["T"], 42, force=True)
        yield connection


@pytest.fixture(scope="module")
def config(tmp_path_factory: pytest.TempPathFactory) -> LoaderConfig:
    base = load_config(REPO_CONFIG)
    work = tmp_path_factory.mktemp("loader")
    destination = base.destination.model_copy(update={"path": work / "warehouse.duckdb"})
    return base.model_copy(update={"stage_dir": work / "stage", "destination": destination})


def _run_all(config: LoaderConfig, mode: LoadMode | None = None) -> dict[str, int]:
    """Rows written per table (every run also passes the source/target count check)."""
    source = PostgresSource(db.connect(TEST_DB))
    dest = _destination(config)
    try:
        runner = Runner(config, source, dest)
        return {name: runner.run(t, mode).rows_written for name, t in _postgres_tables(config)}
    finally:
        source.close()
        dest.close()


def _postgres_tables(config: LoaderConfig) -> list[tuple[str, TableConfig]]:
    return [(n, t) for n, t in config.tables.items() if t.source_type == "postgres"]


def _destination(config: LoaderConfig) -> DuckDBDestination:
    return DuckDBDestination(config.destination.path)


def _query(config: LoaderConfig, query: str) -> list[tuple[object, ...]]:
    dest = _destination(config)
    try:
        return dest._conn.execute(query).fetchall()
    finally:
        dest.close()


def _scalar(conn: db.Connection, query: str) -> int:
    row = conn.execute(query).fetchone()
    assert row is not None
    return int(str(row[0]))


def test_first_load_copies_every_table(source_conn: db.Connection, config: LoaderConfig) -> None:
    written = _run_all(config)
    for name, table in _postgres_tables(config):
        assert written[name] == _scalar(source_conn, f"select count(*) from {table.source}")  # noqa: S608


def test_raw_contract_names_types_and_technical_columns(config: LoaderConfig) -> None:
    columns = _query(
        config,
        "select column_name, data_type from information_schema.columns"
        " where table_schema = 'RAW' and table_name = 'TRANSACTIONS' order by ordinal_position",
    )
    types = dict((str(n), str(t)) for n, t in columns)
    assert [str(n) for n, _ in columns][-3:] == TECHNICAL
    assert types["amount"] == "DECIMAL(18,2)"
    assert types["booking_ts"] == "TIMESTAMP"  # timestamptz -> naive UTC
    assert types["transaction_id"] == "BIGINT"
    pk = _query(config, "select record_pk from RAW.DELETED_RECORDS limit 1")
    assert pk == [] or str(pk[0][0]).startswith("{")


def test_rerun_writes_nothing(config: LoaderConfig) -> None:
    written = _run_all(config)
    # branches is a full refresh: rewritten on every run by design.
    assert {name: n for name, n in written.items() if name != "branches" and n} == {}


def test_mutations_flow_as_new_versions_and_deletions(
    source_conn: db.Connection, config: LoaderConfig
) -> None:
    mutate(source_conn, days=2)
    written = _run_all(config)
    assert written["transactions"] > 0
    assert written["deleted_records"] == _scalar(
        source_conn, "select count(*) from audit.deleted_records"
    )
    # Incremental keeps every version; merge keeps one row per key.
    versions = _query(
        config, "select count(*) - count(distinct transaction_id) from RAW.TRANSACTIONS"
    )
    assert int(str(versions[0][0])) > 0
    assert _query(config, "select count(*) = count(distinct loan_id) from RAW.LOANS") == [(True,)]
    assert _run_all(config)["transactions"] == 0


def test_new_source_column_reaches_raw(source_conn: db.Connection, config: LoaderConfig) -> None:
    apply_pending(source_conn)
    mutate(source_conn, days=1)
    _run_all(config)
    filled = _query(config, "select count(channel) from RAW.TRANSACTIONS")
    assert int(str(filled[0][0])) > 0
    audit = _query(config, "select count(*) from AUDIT.load_runs where status <> 'success'")
    assert audit == [(0,)]
