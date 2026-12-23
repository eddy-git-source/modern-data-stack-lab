from collections import Counter

from datalab_datagen.population import build_population
from datalab_datagen.profiles import PROFILES
from datalab_datagen.rng import rng_for
from datalab_datagen.transactions import (
    TX_COLUMNS,
    TxWindow,
    counterparty_pool,
    generate_transactions,
)

POP = build_population(PROFILES["T"], 4)
VIEW = POP.account_view()
POOL = counterparty_pool(4, size=200)


def _generate(
    n: int = 50_000, **kwargs: object
) -> tuple[tuple[str, ...], list[tuple[object, ...]]]:
    window = TxWindow(n=n, day_lo=10, day_hi=40, first_id=1_000, **kwargs)  # type: ignore[arg-type]
    return generate_transactions(rng_for(4, "test"), VIEW, POOL, window)


def _col(names: tuple[str, ...], rows: list[tuple[object, ...]], name: str) -> list[object]:
    i = names.index(name)
    return [row[i] for row in rows]


def test_generation_is_deterministic() -> None:
    assert _generate(2_000) == _generate(2_000)


def test_ids_are_sequential_and_duplicates_are_double_postings() -> None:
    names, rows = _generate()
    ids = _col(names, rows, "transaction_id")
    assert ids == list(range(1_000, 1_000 + len(rows)))
    extra = len(rows) - 50_000
    assert 50 < extra < 160  # 0.2 % of 50 000 = 100 expected
    references = Counter(_col(names, rows, "reference"))
    assert sum(1 for c in references.values() if c > 1) == extra


def test_amount_sign_follows_transaction_type() -> None:
    names, rows = _generate()
    for kind, amount in zip(
        _col(names, rows, "transaction_type"), _col(names, rows, "amount"), strict=True
    ):
        value = float(str(amount))
        if kind in {"transfer_in", "salary", "interest"}:
            assert value >= 0
        else:
            assert value <= 0


def test_card_id_only_on_card_payments() -> None:
    names, rows = _generate()
    for kind, card in zip(
        _col(names, rows, "transaction_type"), _col(names, rows, "card_id"), strict=True
    ):
        assert (card is not None) == (kind == "card_payment")


def test_invalid_currencies_are_rare_and_multiple_currencies_present() -> None:
    names, rows = _generate()
    currencies = Counter(_col(names, rows, "currency"))
    invalid = sum(
        c for code, c in currencies.items() if code not in {"EUR", "USD", "GBP", "CHF", "JPY"}
    )
    assert 0.0003 < invalid / len(rows) < 0.003
    assert {"EUR", "USD", "GBP", "CHF", "JPY"} <= set(currencies)


def test_business_dates_stay_in_window_unless_late() -> None:
    names, rows = _generate(late_rate=0.0)
    days = {str(ts)[:10] for ts in _col(names, rows, "booking_ts")}
    assert min(days) >= "2025-01-11"
    assert max(days) <= "2025-02-09"
    names, rows = _generate(late_rate=0.03)
    late = sum(str(ts)[:10] < "2025-01-11" for ts in _col(names, rows, "booking_ts"))
    assert late > 0


def test_channel_column_only_after_schema_evolution() -> None:
    names, _ = _generate(1_000)
    assert names == TX_COLUMNS
    names, rows = _generate(1_000, with_channel=True)
    assert names[-1] == "channel"
    assert set(_col(names, rows, "channel")) <= {"mobile", "web", "branch", "pos", "atm"}
