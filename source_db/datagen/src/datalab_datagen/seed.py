"""Initial load: rebuild the source schema and generate the full history of a volume profile."""

import logging
import time
from collections.abc import Callable, Sequence

from datalab_datagen import rows as r
from datalab_datagen.dates import day_to_date
from datalab_datagen.db import Connection, copy_rows, read_sql, table_exists
from datalab_datagen.migrations import apply_pending
from datalab_datagen.population import AccountView, build_population
from datalab_datagen.profiles import START_DATE, VolumeProfile
from datalab_datagen.rng import rng_for
from datalab_datagen.transactions import TxWindow, counterparty_pool, generate_transactions

log = logging.getLogger(__name__)

RowsFn = Callable[[int, int], list[r.Row]]


class SourceNotEmptyError(RuntimeError):
    pass


def has_data(conn: Connection) -> bool:
    if not table_exists(conn, "bank.transactions"):
        return False
    row = conn.execute("select exists (select 1 from bank.transactions)").fetchone()
    return bool(row and row[0])


def reset_schemas(conn: Connection) -> None:
    conn.execute("drop schema if exists bank cascade")
    conn.execute("drop schema if exists audit cascade")
    conn.commit()


def _load(conn: Connection, table: str, columns: Sequence[str], rows: list[r.Row]) -> int:
    count = copy_rows(conn, table, columns, rows)
    conn.commit()
    return count


def _load_chunked(
    conn: Connection, table: str, columns: Sequence[str], total: int, fn: RowsFn
) -> int:
    count = 0
    for _, start, stop in r.chunks(total):
        count += copy_rows(conn, table, columns, fn(start, stop))
        conn.commit()
    return count


def _load_transactions(
    conn: Connection, profile: VolumeProfile, seed: int, accounts_view: AccountView
) -> int:
    counterparties = counterparty_pool(seed)
    next_id = 1
    for index, start, stop in r.chunks(profile.n_transactions):
        window = TxWindow(n=stop - start, day_lo=0, day_hi=profile.history_days, first_id=next_id)
        names, rows = generate_transactions(
            rng_for(seed, "transactions", index), accounts_view, counterparties, window
        )
        next_id += copy_rows(conn, "bank.transactions", names, rows)
        conn.commit()
        log.info("transactions chunk=%d rows_total=%d", index, next_id - 1)
    return next_id - 1


def seed(
    conn: Connection, profile: VolumeProfile, seed: int, force: bool = False
) -> dict[str, int]:
    if has_data(conn) and not force:
        raise SourceNotEmptyError("the source already contains data; use --force to rebuild it")
    started = time.perf_counter()
    reset_schemas(conn)
    apply_pending(conn, target=1)
    pop = build_population(profile, seed)
    fx = r.fx_rows(seed, 0, profile.history_days)
    counts = {
        "branches": _load(conn, "bank.branches", r.BRANCH_COLUMNS, r.branch_rows(profile, seed)),
        "customers": _load_chunked(
            conn, "bank.customers", r.CUSTOMER_COLUMNS, pop.customers.size,
            lambda s, e: r.customer_rows(pop, seed, s, e),
        ),
        "accounts": _load_chunked(
            conn, "bank.accounts", r.ACCOUNT_COLUMNS, len(pop.accounts.customer),
            lambda s, e: r.account_rows(pop, seed, s, e),
        ),
        "cards": _load_chunked(
            conn, "bank.cards", r.CARD_COLUMNS, len(pop.cards.account),
            lambda s, e: r.card_rows(pop, seed, s, e),
        ),
        "loans": _load(conn, "bank.loans", r.LOAN_COLUMNS, r.loan_rows(pop, seed)),
        "fx_rates": _load(conn, "bank.fx_rates", r.FX_COLUMNS, fx),
    }  # fmt: skip
    log.info("master data loaded counts=%s", counts)
    counts["transactions"] = _load_transactions(conn, profile, seed, pop.account_view())
    conn.execute(read_sql("indexes.sql"))
    conn.execute("analyze")
    conn.execute(
        "insert into audit.datagen_state (seed, size_profile, start_date, simulated_date)"
        " values (%s, %s, %s, %s)",
        (seed, profile.name, START_DATE, day_to_date(profile.history_days - 1)),
    )
    conn.commit()
    log.info("seed done profile=%s seconds=%.1f", profile.name, time.perf_counter() - started)
    return counts
