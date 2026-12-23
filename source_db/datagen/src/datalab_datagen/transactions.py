"""Vectorised generation of transaction rows, shared by `seed` (history) and `mutate` (one day)."""

from collections.abc import Sequence
from dataclasses import dataclass

import numpy as np
import numpy.typing as npt

from datalab_datagen import reference as ref
from datalab_datagen.anomalies import INVALID_CURRENCIES, RATES, mask
from datalab_datagen.dates import START_DAY, days_to_str
from datalab_datagen.iban import french_iban
from datalab_datagen.population import AccountView
from datalab_datagen.rng import rng_for

TX_COLUMNS = (
    "transaction_id", "account_id", "card_id", "booking_ts", "value_date", "amount", "currency",
    "transaction_type", "merchant_name", "merchant_category", "counterparty_iban", "status",
    "reference",
)  # fmt: skip

Row = tuple[object, ...]
IntArray = npt.NDArray[np.int64]

_TYPES = [t[0] for t in ref.TRANSACTION_TYPES]
_TYPE_P = np.array([t[1] for t in ref.TRANSACTION_TYPES])
_TYPE_SIGN = np.array([t[2] for t in ref.TRANSACTION_TYPES])
_TYPE_MU = np.array([t[3] for t in ref.TRANSACTION_TYPES])
_TYPE_SIGMA = np.array([t[4] for t in ref.TRANSACTION_TYPES])
_MERCHANT_MU = np.array([m[2] for m in ref.MERCHANTS])
_MERCHANT_SIGMA = np.array([m[3] for m in ref.MERCHANTS])
_UNITS = np.array(ref.UNITS_PER_EUR)
_CARD = _TYPES.index("card_payment")
_ATM = _TYPES.index("atm_withdrawal")
_TRANSFER_OUT = _TYPES.index("transfer_out")
_TRANSFERS = (_TRANSFER_OUT, _TYPES.index("transfer_in"))
_DIRECT_DEBIT = _TYPES.index("direct_debit")
_JPY = ref.CURRENCIES.index("JPY")


@dataclass(frozen=True)
class TxWindow:
    """How many transactions to create, for which business days, from which identifier."""

    n: int
    day_lo: int
    day_hi: int  # exclusive
    first_id: int
    late_rate: float = 0.0
    reversed_rate: float = 0.003
    with_channel: bool = False


def counterparty_pool(seed: int, size: int = 5_000) -> list[str]:
    rng = rng_for(seed, "counterparties")
    banks = rng.integers(10_000, 99_000, size)
    branches = rng.integers(1, 99_999, size)
    accounts = rng.integers(1, 10**10, size)
    return [
        french_iban(int(b), int(g), int(a))
        for b, g, a in zip(banks, branches, accounts, strict=True)
    ]


def _business_days(
    rng: np.random.Generator, accounts: AccountView, acc: IntArray, w: TxWindow
) -> IntArray:
    lo = np.minimum(np.maximum(accounts.opened_day[acc], w.day_lo), w.day_hi - 1)
    day = lo + (rng.random(len(acc)) * (w.day_hi - lo)).astype(np.int64)
    late = mask(rng, len(acc), w.late_rate)
    day[late] -= rng.integers(1, 11, int(late.sum()))
    return np.asarray(day, dtype=np.int64)


def _amounts(
    rng: np.random.Generator, kind: IntArray, merchant: IntArray, currency: IntArray
) -> npt.NDArray[np.float64]:
    is_card = kind == _CARD
    mu = np.where(is_card, _MERCHANT_MU[merchant], _TYPE_MU[kind])
    sigma = np.where(is_card, _MERCHANT_SIGMA[merchant], _TYPE_SIGMA[kind])
    amount = rng.lognormal(mu, sigma) * _UNITS[currency]
    atm = kind == _ATM
    amount[atm] = np.maximum(10.0, np.round(amount[atm] / 10.0) * 10.0)
    amount = np.where(currency == _JPY, np.round(amount, 0), np.round(amount, 2))
    amount = amount * _TYPE_SIGN[kind]
    amount[mask(rng, len(kind), RATES.zero_amount)] = 0.0
    return np.asarray(amount, dtype=np.float64)


def _timestamps(rng: np.random.Generator, kind: IntArray, day: IntArray) -> list[str]:
    n = len(kind)
    secs = np.where(
        kind == _CARD,
        np.clip(rng.normal(14 * 3600, 4 * 3600, n), 0, 86_399),
        rng.integers(0, 86_400, n),
    ).astype(np.int64)
    instants = START_DAY.astype("datetime64[s]") + (day * 86_400 + secs).astype("timedelta64[s]")
    return np.datetime_as_string(instants, unit="s", timezone="UTC").tolist()  # type: ignore[no-any-return]


def _channels(rng: np.random.Generator, kind: IntArray, merchant: IntArray) -> list[str]:
    online = np.array([m[1] == "online_retail" for m in ref.MERCHANTS])[merchant]
    remote = np.array(["mobile", "web", "branch"])[rng.choice(3, len(kind), p=[0.6, 0.3, 0.1])]
    channel = np.where(kind == _ATM, "atm", remote)
    channel = np.where((kind == _CARD) & online, "web", np.where(kind == _CARD, "pos", channel))
    return channel.tolist()  # type: ignore[no-any-return]


def generate_transactions(
    rng: np.random.Generator, accounts: AccountView, counterparties: list[str], w: TxWindow
) -> tuple[tuple[str, ...], list[Row]]:
    n = w.n
    acc = rng.choice(len(accounts.account_id), size=n, p=accounts.weight).astype(np.int64)
    kind = rng.choice(len(_TYPES), size=n, p=_TYPE_P / _TYPE_P.sum()).astype(np.int64)
    card = accounts.card_id[acc]
    kind[(kind == _CARD) & (card < 0)] = _TRANSFER_OUT  # no card, no card payment
    is_card = kind == _CARD
    merchant = rng.integers(0, len(ref.MERCHANTS), n)

    currency = accounts.currency[acc].copy()
    foreign = is_card & (rng.random(n) < 0.05)
    currency[foreign] = rng.integers(1, len(ref.CURRENCIES), int(foreign.sum()))

    day = _business_days(rng, accounts, acc, w)
    shift = np.isin(kind, (*_TRANSFERS, _DIRECT_DEBIT))
    value_day = day + np.where(shift, rng.integers(0, 3, n), 0)
    amount = _amounts(rng, kind, merchant, currency)

    currency_code = np.array(ref.CURRENCIES)[currency].astype(object)
    bad_currency = mask(rng, n, RATES.invalid_currency)
    currency_code[bad_currency] = rng.choice(INVALID_CURRENCIES, int(bad_currency.sum()))

    merchant_name = np.full(n, None, dtype=object)
    merchant_name[is_card] = np.array([m[0] for m in ref.MERCHANTS], dtype=object)[
        merchant[is_card]
    ]
    is_dd = kind == _DIRECT_DEBIT
    creditors = np.array(ref.DIRECT_DEBIT_CREDITORS, dtype=object)
    merchant_name[is_dd] = creditors[rng.integers(0, len(creditors), int(is_dd.sum()))]
    category = np.full(n, None, dtype=object)
    category[is_card] = np.array([m[1] for m in ref.MERCHANTS], dtype=object)[merchant[is_card]]
    category[is_dd] = "utilities"
    category[is_card & mask(rng, n, RATES.missing_merchant_category)] = None

    counterparty = np.full(n, None, dtype=object)
    is_transfer = np.isin(kind, _TRANSFERS)
    pool = np.array(counterparties, dtype=object)
    counterparty[is_transfer] = pool[rng.integers(0, len(pool), int(is_transfer.sum()))]

    status = np.where(mask(rng, n, w.reversed_rate), "reversed", "booked")
    columns: list[Sequence[object]] = [
        np.array(accounts.account_id)[acc].tolist(),
        [
            int(c) if c > 0 and k else None
            for c, k in zip(card.tolist(), is_card.tolist(), strict=True)
        ],
        _timestamps(rng, kind, day),
        days_to_str(value_day),
        amount.tolist(),
        currency_code.tolist(),
        np.array(_TYPES)[kind].tolist(),
        merchant_name.tolist(),
        category.tolist(),
        counterparty.tolist(),
        status.tolist(),
        [f"REF{w.first_id + i:012d}" for i in range(n)],
    ]
    names: tuple[str, ...] = TX_COLUMNS
    if w.with_channel:
        columns.append(_channels(rng, kind, merchant))
        names = (*TX_COLUMNS, "channel")

    # Double postings: same content and reference, new identifier, appended to the batch.
    duplicates = np.flatnonzero(mask(rng, n, RATES.duplicate_transaction)).tolist()
    order = list(range(n)) + duplicates
    rows: list[Row] = []
    for offset, i in enumerate(order):
        rows.append((w.first_id + offset, *(col[i] for col in columns)))
    return names, rows
