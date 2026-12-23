"""One simulated business day: the changes a core banking system would produce overnight.

New transactions (some arriving late, some double-posted), corrections and reversals of recent
transactions, hard deletes (captured in audit.deleted_records), customer address changes (SCD2
material), loan balance updates and the day's FX rates. Deterministic for a given (seed, batch).
"""

import logging
from dataclasses import dataclass
from datetime import date, timedelta

import numpy as np

from datalab_datagen import reference as ref
from datalab_datagen.anomalies import RATES
from datalab_datagen.dates import date_to_day
from datalab_datagen.db import Connection, copy_rows
from datalab_datagen.migrations import current_version
from datalab_datagen.population import AccountView
from datalab_datagen.profiles import get_profile
from datalab_datagen.rng import rng_for
from datalab_datagen.rows import FX_COLUMNS, fx_rows
from datalab_datagen.transactions import TxWindow, counterparty_pool, generate_transactions

log = logging.getLogger(__name__)

CORRECTION_RATE = 0.001  # of transactions booked in the last 30 days
REVERSAL_RATE = 0.0005
DELETION_RATE = 0.0002  # of transactions booked in the last 7 days
CARD_DELETION_RATE = 0.001
ADDRESS_CHANGE_RATE = 0.003
LOAN_DPD_CHANGE_RATE = 0.01


@dataclass(frozen=True)
class State:
    seed: int
    size_profile: str
    simulated_date: date
    batches_applied: int


def read_state(conn: Connection) -> State:
    row = conn.execute(
        "select seed, size_profile, simulated_date, batches_applied from audit.datagen_state"
    ).fetchone()
    if row is None:
        raise RuntimeError("no generator state: run `datagen seed` first")
    seed, size, simulated, batches = row
    if not isinstance(simulated, date):
        raise TypeError(f"unexpected simulated_date type: {type(simulated).__name__}")
    return State(int(str(seed)), str(size), simulated, int(str(batches)))


def _sample(rng: np.random.Generator, ids: list[int], rate: float) -> list[int]:
    if not ids:
        return []
    k = min(len(ids), max(1, round(len(ids) * rate)))
    return sorted(int(i) for i in rng.choice(np.asarray(ids), size=k, replace=False))


def _ids(conn: Connection, query: str, params: tuple[object, ...] = ()) -> list[int]:
    return [int(str(r[0])) for r in conn.execute(query, params)]


def _account_view(conn: Connection, seed: int) -> AccountView:
    rows = conn.execute(
        "select a.account_id, a.currency, a.opened_on, coalesce(min(c.card_id), -1)"
        " from bank.accounts a left join bank.cards c"
        "   on c.account_id = a.account_id and c.status = 'active'"
        " where a.status = 'open' group by a.account_id order by a.account_id"
    ).fetchall()
    weights = rng_for(seed, "mutate-weights", len(rows)).lognormal(0.0, 1.0, len(rows))
    return AccountView(
        account_id=np.array([int(str(r[0])) for r in rows], dtype=np.int64),
        currency=np.array([ref.CURRENCIES.index(str(r[1])) for r in rows], dtype=np.int64),
        opened_day=np.array([date_to_day(r[2]) for r in rows], dtype=np.int64),  # type: ignore[arg-type]
        card_id=np.array([int(str(r[3])) for r in rows], dtype=np.int64),
        weight=weights / weights.sum(),
    )


def _new_transactions(
    conn: Connection, rng: np.random.Generator, state: State, day: int, version: int
) -> int:
    row = conn.execute(
        "select coalesce(max(transaction_id), 0) + 1 from bank.transactions"
    ).fetchone()
    if row is None:
        raise RuntimeError("could not read the next transaction id")
    window = TxWindow(
        n=get_profile(state.size_profile).daily_transactions, day_lo=day, day_hi=day + 1,
        first_id=int(str(row[0])), late_rate=RATES.late_transaction, with_channel=version >= 2,
    )  # fmt: skip
    names, rows = generate_transactions(
        rng, _account_view(conn, state.seed), counterparty_pool(state.seed), window
    )
    return copy_rows(conn, "bank.transactions", names, rows)


def _correct_and_reverse(
    conn: Connection, rng: np.random.Generator, today: date
) -> tuple[int, int]:
    recent = _ids(
        conn,
        "select transaction_id from bank.transactions where booking_ts >= %s and status = 'booked'"
        " order by transaction_id",
        (today - timedelta(days=30),),
    )
    corrected = _sample(rng, recent, CORRECTION_RATE)
    factors = np.round(rng.uniform(0.9, 1.1, len(corrected)), 4).tolist()
    conn.execute(
        "update bank.transactions t set amount = round(t.amount * v.factor, 2)"
        " from unnest(%s::bigint[], %s::numeric[]) as v(id, factor) where t.transaction_id = v.id",
        (corrected, factors),
    )
    reversed_ids = _sample(rng, recent, REVERSAL_RATE)
    conn.execute(
        "update bank.transactions set status = 'reversed' where transaction_id = any(%s)",
        (reversed_ids,),
    )
    return len(corrected), len(reversed_ids)


def _delete_records(conn: Connection, rng: np.random.Generator, today: date) -> tuple[int, int]:
    recent = _ids(
        conn,
        "select transaction_id from bank.transactions where booking_ts >= %s"
        " order by transaction_id",
        (today - timedelta(days=7),),
    )
    deleted_tx = _sample(rng, recent, DELETION_RATE)
    conn.execute("delete from bank.transactions where transaction_id = any(%s)", (deleted_tx,))
    inactive_cards = _ids(
        conn, "select card_id from bank.cards where status <> 'active' order by card_id"
    )
    deleted_cards = _sample(rng, inactive_cards, CARD_DELETION_RATE)
    conn.execute("delete from bank.cards where card_id = any(%s)", (deleted_cards,))
    return len(deleted_tx), len(deleted_cards)


def _move_customers(conn: Connection, rng: np.random.Generator, version: int) -> int:
    customers = _ids(conn, "select customer_id from bank.customers order by customer_id")
    moved = _sample(rng, customers, ADDRESS_CHANGE_RATE)
    city = rng.integers(0, len(ref.CITIES), len(moved))
    street = rng.integers(0, len(ref.STREETS), len(moved))
    number = rng.integers(1, 200, len(moved))
    language = rng.choice(len(ref.LANGUAGES), len(moved), p=ref.LANGUAGE_WEIGHTS)
    for j, customer_id in enumerate(moved):
        name, postal, country = ref.CITIES[city[j]]
        address = f"{number[j]} {ref.STREETS[street[j]]}"
        conn.execute(
            "update bank.customers set address_line = %s, postal_code = %s, city = %s,"
            " country_code = %s where customer_id = %s",
            (address, postal, name, country, customer_id),
        )
        if version >= 2:
            conn.execute(
                "update bank.customers set preferred_language = %s where customer_id = %s",
                (ref.LANGUAGES[language[j]], customer_id),
            )
    return len(moved)


def _update_loans(conn: Connection, rng: np.random.Generator) -> int:
    cur = conn.execute(
        "update bank.loans set outstanding_balance = greatest(0, round(outstanding_balance"
        " - principal / greatest(maturity_date - start_date, 1), 2)) where status = 'active'"
    )
    active = _ids(conn, "select loan_id from bank.loans where status = 'active' order by loan_id")
    changed = _sample(rng, active, LOAN_DPD_CHANGE_RATE)
    cured = (rng.random(len(changed)) < 0.5).tolist()  # drawn here, not with SQL random()
    conn.execute(
        "update bank.loans l set days_past_due = case when l.days_past_due > 0 and v.cured"
        " then 0 else l.days_past_due + 1 end"
        " from unnest(%s::bigint[], %s::boolean[]) as v(id, cured) where l.loan_id = v.id",
        (changed, cured),
    )
    return cur.rowcount


def _fx_for_day(conn: Connection, seed: int, day: int) -> int:
    previous = {
        str(q): float(str(rate))
        for q, rate in conn.execute(
            "select distinct on (quote_currency) quote_currency, rate from bank.fx_rates"
            " order by quote_currency, rate_date desc"
        )
    }
    return copy_rows(conn, "bank.fx_rates", FX_COLUMNS, fx_rows(seed, day, day + 1, previous))


def apply_day(conn: Connection, state: State) -> tuple[State, dict[str, int]]:
    today = state.simulated_date + timedelta(days=1)
    batch = state.batches_applied + 1
    rng = rng_for(state.seed, "mutate", batch)
    version = current_version(conn)
    corrected, reversed_count = _correct_and_reverse(conn, rng, today)
    deleted_tx, deleted_cards = _delete_records(conn, rng, today)
    counts = {
        "new_transactions": _new_transactions(conn, rng, state, date_to_day(today), version),
        "corrected": corrected,
        "reversed": reversed_count,
        "deleted_transactions": deleted_tx,
        "deleted_cards": deleted_cards,
        "address_changes": _move_customers(conn, rng, version),
        "loan_updates": _update_loans(conn, rng),
        "fx_rates": _fx_for_day(conn, state.seed, date_to_day(today)),
    }
    conn.execute(
        "update audit.datagen_state"
        " set simulated_date = %s, batches_applied = %s, updated_at = now()",
        (today, batch),
    )
    conn.commit()
    log.info("mutate day=%s batch=%d counts=%s", today, batch, counts)
    return State(state.seed, state.size_profile, today, batch), counts


def mutate(conn: Connection, days: int = 1) -> list[dict[str, int]]:
    state = read_state(conn)
    results = []
    for _ in range(days):
        state, counts = apply_day(conn, state)
        results.append(counts)
    return results
