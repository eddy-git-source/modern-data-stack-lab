"""Integration tests against a real PostgreSQL (`just db-up` locally, a service container in CI).

They run in a dedicated `datagen_test` database so the development source is never touched.
"""

from collections.abc import Iterator

import psycopg
import pytest
from psycopg import sql

from datalab_datagen import db
from datalab_datagen.cli import stats
from datalab_datagen.migrations import apply_pending, current_version
from datalab_datagen.mutate import mutate, read_state
from datalab_datagen.profiles import PROFILES
from datalab_datagen.seed import SourceNotEmptyError, seed

pytestmark = pytest.mark.integration

TEST_DB = "datagen_test"
TINY = PROFILES["T"]

CONTENT_HASH = """
select md5(string_agg(t::text, '|' order by t.transaction_id)) from (
    select transaction_id, account_id, card_id, booking_ts, value_date, amount, currency,
           transaction_type, merchant_name, merchant_category, counterparty_iban, status, reference
    from bank.transactions
) t
"""


@pytest.fixture(scope="module")
def conn() -> Iterator[db.Connection]:
    with psycopg.connect(**db.connection_kwargs(), autocommit=True) as admin:  # type: ignore[arg-type]
        query = "select 1 from pg_database where datname = %s"
        if not admin.execute(query, (TEST_DB,)).fetchone():
            admin.execute(sql.SQL("create database {}").format(sql.Identifier(TEST_DB)))
    with db.connect(TEST_DB) as connection:
        yield connection


def _scalar(conn: db.Connection, query: str) -> object:
    row = conn.execute(query).fetchone()
    assert row is not None
    return row[0]


def test_seed_loads_every_table_with_referential_integrity(conn: db.Connection) -> None:
    counts = seed(conn, TINY, 42, force=True)
    assert counts["branches"] == TINY.n_branches
    assert counts["customers"] > TINY.n_customers  # genuine + duplicates
    assert TINY.n_transactions < counts["transactions"] < TINY.n_transactions * 1.01
    assert stats(conn)["counts"] == counts
    orphans = _scalar(
        conn,
        "select count(*) from bank.transactions t"
        " left join bank.accounts a using (account_id) where a.account_id is null",
    )
    assert orphans == 0
    assert _scalar(conn, "select to_regclass('bank.ix_transactions_updated_at') is not null")
    assert current_version(conn) == 1


def test_seed_is_deterministic(conn: db.Connection) -> None:
    seed(conn, TINY, 42, force=True)
    first = _scalar(conn, CONTENT_HASH)
    seed(conn, TINY, 42, force=True)
    assert _scalar(conn, CONTENT_HASH) == first
    seed(conn, TINY, 43, force=True)
    assert _scalar(conn, CONTENT_HASH) != first


def test_seed_refuses_to_overwrite_without_force(conn: db.Connection) -> None:
    seed(conn, TINY, 42, force=True)
    with pytest.raises(SourceNotEmptyError):
        seed(conn, TINY, 42)


def test_mutate_produces_new_late_corrected_and_deleted_records(conn: db.Connection) -> None:
    seed(conn, TINY, 42, force=True)
    before = read_state(conn)
    max_id = _scalar(conn, "select max(transaction_id) from bank.transactions")
    results = mutate(conn, days=3)
    after = read_state(conn)
    assert (after.simulated_date - before.simulated_date).days == 3
    assert after.batches_applied == 3
    assert all(r["new_transactions"] >= TINY.daily_transactions for r in results)
    assert sum(r["deleted_transactions"] for r in results) >= 3
    deleted = _scalar(
        conn, "select count(*) from audit.deleted_records where table_name = 'transactions'"
    )
    assert deleted == sum(r["deleted_transactions"] for r in results)
    updated = _scalar(conn, "select count(*) from bank.transactions where updated_at > created_at")
    assert int(str(updated)) >= sum(r["corrected"] + r["reversed"] for r in results) - 3
    moved = _scalar(conn, "select count(*) from bank.customers where updated_at > created_at")
    assert int(str(moved)) >= 1
    late = conn.execute(
        "select count(*) from bank.transactions"
        " where transaction_id > %s and booking_ts::date <= %s",
        (max_id, before.simulated_date),
    ).fetchone()
    # ~3 % of ~250 new rows arrive with a past business date; fixed seed, so deterministic.
    assert late is not None and int(str(late[0])) >= 1


def test_evolve_adds_columns_once_and_mutate_fills_them(conn: db.Connection) -> None:
    seed(conn, TINY, 42, force=True)
    assert [m.version for m in apply_pending(conn)] == [2]
    assert apply_pending(conn) == []
    mutate(conn, days=1)
    channels = _scalar(conn, "select count(channel) from bank.transactions")
    assert int(str(channels)) >= TINY.daily_transactions
    languages = _scalar(conn, "select count(preferred_language) from bank.customers")
    assert int(str(languages)) >= 1
