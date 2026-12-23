"""Customers, accounts and cards as compact numpy arrays.

The whole population is held as small integer arrays (a few tens of MB even for profile L);
text columns are only materialised chunk by chunk when rows are emitted.
Identifiers are positional: ``customer_id = index + 1`` (same for accounts and cards).
Day values are offsets from ``START_DATE`` (negative = before the simulated history).
"""

from dataclasses import dataclass

import numpy as np
import numpy.typing as npt

from datalab_datagen import reference as ref
from datalab_datagen.anomalies import RATES, mask
from datalab_datagen.profiles import VolumeProfile
from datalab_datagen.rng import rng_for

IntArray = npt.NDArray[np.int64]
FloatArray = npt.NDArray[np.float64]


@dataclass(frozen=True)
class Customers:
    first_name: IntArray
    last_name: IntArray
    birth_days: IntArray  # days before START_DATE
    city: IntArray
    street: IntArray
    street_no: IntArray
    segment: IntArray
    kyc: IntArray
    branch: IntArray  # branch index
    since: IntArray  # customer-since day offset
    duplicate_of: IntArray  # source customer index, -1 if genuine

    @property
    def size(self) -> int:
        return len(self.first_name)


@dataclass(frozen=True)
class AccountView:
    """What transaction generation needs to know about accounts."""

    account_id: IntArray
    currency: IntArray  # index into reference.CURRENCIES
    opened_day: IntArray
    card_id: IntArray  # first card id, -1 if none
    weight: FloatArray  # activity probability, sums to 1


@dataclass(frozen=True)
class Accounts:
    customer: IntArray  # customer index
    branch: IntArray
    account_type: IntArray
    currency: IntArray
    opened_day: IntArray
    weight: FloatArray


@dataclass(frozen=True)
class Cards:
    account: IntArray  # account index
    is_credit: npt.NDArray[np.bool_]


@dataclass(frozen=True)
class Population:
    profile: VolumeProfile
    customers: Customers
    accounts: Accounts
    cards: Cards

    def account_view(self) -> AccountView:
        n_accounts = len(self.accounts.customer)
        first_card = np.full(n_accounts, -1, dtype=np.int64)
        # Cards are sorted by account: the first occurrence is the account's first card.
        owners, first_index = np.unique(self.cards.account, return_index=True)
        first_card[owners] = first_index + 1
        return AccountView(
            account_id=np.arange(n_accounts, dtype=np.int64) + 1,
            currency=self.accounts.currency,
            opened_day=self.accounts.opened_day,
            card_id=first_card,
            weight=self.accounts.weight,
        )


def _choice(rng: np.random.Generator, n_options: int, size: int, p: tuple[float, ...]) -> IntArray:
    return rng.choice(n_options, size=size, p=np.asarray(p) / sum(p)).astype(np.int64)


def build_customers(profile: VolumeProfile, seed: int) -> Customers:
    rng = rng_for(seed, "customers")
    n = profile.n_customers
    genuine = {
        "first_name": rng.integers(0, len(ref.FIRST_NAMES), n),
        "last_name": rng.integers(0, len(ref.LAST_NAMES), n),
        "birth_days": rng.integers(18 * 365, 90 * 365, n),
        "city": rng.integers(0, len(ref.CITIES), n),
        "street": rng.integers(0, len(ref.STREETS), n),
        "street_no": rng.integers(1, 200, n),
        "segment": _choice(rng, len(ref.SEGMENTS), n, ref.SEGMENT_WEIGHTS),
        "kyc": _choice(rng, len(ref.KYC_STATUSES), n, ref.KYC_WEIGHTS),
        "branch": rng.integers(0, profile.n_branches, n),
        "since": rng.integers(-3650, profile.history_days - 1, n),
    }
    # Duplicates: the same person onboarded twice, later, under a new identifier.
    source = np.flatnonzero(mask(rng, n, RATES.duplicate_customer))
    columns = {
        name: np.concatenate([values, values[source]]).astype(np.int64)
        for name, values in genuine.items()
    }
    columns["since"][n:] = np.maximum(columns["since"][n:], 0) + rng.integers(1, 30, len(source))
    columns["since"] = np.minimum(columns["since"], profile.history_days - 1)
    duplicate_of = np.concatenate([np.full(n, -1), source]).astype(np.int64)
    return Customers(**columns, duplicate_of=duplicate_of)


def build_accounts(profile: VolumeProfile, customers: Customers, seed: int) -> Accounts:
    rng = rng_for(seed, "accounts")
    per_customer = 1 + rng.poisson(0.5, customers.size)
    owner = np.repeat(np.arange(customers.size, dtype=np.int64), per_customer)
    n = len(owner)
    opened = customers.since[owner] + rng.integers(0, 365, n)
    return Accounts(
        customer=owner,
        branch=customers.branch[owner],
        account_type=_choice(rng, len(ref.ACCOUNT_TYPES), n, ref.ACCOUNT_TYPE_WEIGHTS),
        currency=_choice(rng, len(ref.CURRENCIES), n, ref.CURRENCY_WEIGHTS),
        opened_day=np.minimum(opened, profile.history_days - 1),
        weight=_normalise(rng.lognormal(0.0, 1.0, n)),
    )


def build_cards(accounts: Accounts, seed: int) -> Cards:
    rng = rng_for(seed, "cards")
    is_current = accounts.account_type == ref.ACCOUNT_TYPES.index("current")
    debit_owner = np.flatnonzero(is_current & (rng.random(len(is_current)) < 0.85))
    credit_owner = debit_owner[rng.random(len(debit_owner)) < 0.15]
    owner = np.concatenate([debit_owner, credit_owner]).astype(np.int64)
    is_credit = np.concatenate([np.zeros(len(debit_owner), bool), np.ones(len(credit_owner), bool)])
    order = np.argsort(owner, kind="stable")
    return Cards(account=owner[order], is_credit=is_credit[order])


def build_population(profile: VolumeProfile, seed: int) -> Population:
    customers = build_customers(profile, seed)
    accounts = build_accounts(profile, customers, seed)
    return Population(profile, customers, accounts, build_cards(accounts, seed))


def _normalise(weights: FloatArray) -> FloatArray:
    return weights / weights.sum()
