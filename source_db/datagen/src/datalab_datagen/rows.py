"""Row emitters for reference and master-data tables (branches, customers, accounts, cards,
loans, fx rates). Large tables are emitted chunk by chunk to keep memory bounded."""

from collections.abc import Iterator

import numpy as np

from datalab_datagen import reference as ref
from datalab_datagen.anomalies import (
    INVALID_BIRTH_DATES,
    INVALID_COUNTRIES,
    RATES,
    corrupt_email,
    corrupt_iban,
    mask,
)
from datalab_datagen.dates import days_to_str
from datalab_datagen.iban import french_iban
from datalab_datagen.population import Population
from datalab_datagen.profiles import VolumeProfile
from datalab_datagen.rng import rng_for

CHUNK = 100_000
Row = tuple[object, ...]

BRANCH_COLUMNS = ("branch_id", "branch_code", "branch_name", "city", "country_code", "opened_on")
CUSTOMER_COLUMNS = (
    "customer_id", "first_name", "last_name", "birth_date", "email", "phone", "address_line",
    "postal_code", "city", "country_code", "segment", "kyc_status", "home_branch_id",
)  # fmt: skip
ACCOUNT_COLUMNS = (
    "account_id", "customer_id", "branch_id", "iban", "account_type", "currency", "status",
    "opened_on", "overdraft_limit",
)  # fmt: skip
CARD_COLUMNS = (
    "card_id", "account_id", "pan_last4", "card_type", "network", "status", "issued_on",
    "expires_on", "daily_limit",
)  # fmt: skip
LOAN_COLUMNS = (
    "loan_id", "customer_id", "account_id", "product", "principal", "currency", "interest_rate",
    "start_date", "maturity_date", "outstanding_balance", "status", "days_past_due",
)  # fmt: skip
FX_COLUMNS = ("rate_date", "base_currency", "quote_currency", "rate")


def chunks(total: int, size: int = CHUNK) -> Iterator[tuple[int, int, int]]:
    """Yield (chunk_index, start, stop); chunk boundaries are fixed for determinism."""
    for index, start in enumerate(range(0, total, size)):
        yield index, start, min(start + size, total)


def branch_rows(profile: VolumeProfile, seed: int) -> list[Row]:
    rng = rng_for(seed, "branches")
    n = profile.n_branches
    city = rng.integers(0, len(ref.CITIES), n).tolist()
    opened = days_to_str(rng.integers(-15_000, -365, n))
    return [
        (
            i + 1,
            f"BR{i + 1:04d}",
            f"Agence {ref.CITIES[c][0]} {i + 1}",
            ref.CITIES[c][0],
            ref.CITIES[c][2],
            opened[i],
        )
        for i, c in enumerate(city)
    ]


def customer_rows(pop: Population, seed: int, start: int, stop: int) -> list[Row]:
    c = pop.customers
    rng = rng_for(seed, "customer-rows", start // CHUNK)
    n = stop - start
    rows: list[Row] = []
    bad_email = mask(rng, n, RATES.invalid_email)
    no_email = mask(rng, n, RATES.missing_email)
    bad_country = mask(rng, n, RATES.invalid_country)
    bad_birth = mask(rng, n, RATES.invalid_birth_date)
    email_variant = rng.integers(0, 3, n)
    phones = rng.integers(0, 10**8, n)
    birth = days_to_str(-c.birth_days[start:stop])
    for j, i in enumerate(range(start, stop)):
        first = ref.FIRST_NAMES[c.first_name[i]]
        last = ref.LAST_NAMES[c.last_name[i]]
        source = int(c.duplicate_of[i]) if c.duplicate_of[i] >= 0 else i
        email: str | None = f"{first}.{last}{source + 1}@example.com".lower()
        if c.duplicate_of[i] >= 0:
            email = f"{first}.{last}{source + 1}@EXAMPLE.COM"  # same person, different casing
        if bad_email[j]:
            email = corrupt_email(str(email), int(email_variant[j]))
        if no_email[j]:
            email = None
        city, postal, country = ref.CITIES[c.city[i]]
        if bad_country[j]:
            country = INVALID_COUNTRIES[j % len(INVALID_COUNTRIES)]
        rows.append((
            i + 1, first, last,
            INVALID_BIRTH_DATES[j % 2] if bad_birth[j] else birth[j],
            email, f"+33 6{phones[j]:08d}",
            f"{c.street_no[i]} {ref.STREETS[c.street[i]]}", postal, city, country,
            ref.SEGMENTS[c.segment[i]], ref.KYC_STATUSES[c.kyc[i]], int(c.branch[i]) + 1,
        ))  # fmt: skip
    return rows


def account_rows(pop: Population, seed: int, start: int, stop: int) -> list[Row]:
    a = pop.accounts
    rng = rng_for(seed, "account-rows", start // CHUNK)
    n = stop - start
    bad_iban = mask(rng, n, RATES.invalid_iban)
    frozen = mask(rng, n, 0.03)
    overdraft = rng.choice([500, 1000, 2000], n)
    opened = days_to_str(a.opened_day[start:stop])
    current = ref.ACCOUNT_TYPES.index("current")
    rows: list[Row] = []
    for j, i in enumerate(range(start, stop)):
        iban = french_iban(ref.BANK_CODE, int(a.branch[i]) + 1, i + 1)
        rows.append((
            i + 1, int(a.customer[i]) + 1, int(a.branch[i]) + 1,
            corrupt_iban(iban) if bad_iban[j] else iban,
            ref.ACCOUNT_TYPES[a.account_type[i]], ref.CURRENCIES[a.currency[i]],
            "frozen" if frozen[j] else "open", opened[j],
            int(overdraft[j]) if a.account_type[i] == current else 0,
        ))  # fmt: skip
    return rows


def card_rows(pop: Population, seed: int, start: int, stop: int) -> list[Row]:
    cards = pop.cards
    rng = rng_for(seed, "card-rows", start // CHUNK)
    n = stop - start
    issued_day = pop.accounts.opened_day[cards.account[start:stop]] + rng.integers(0, 30, n)
    expires_day = issued_day + 3 * 365
    issued, expires = days_to_str(issued_day), days_to_str(expires_day)
    blocked = mask(rng, n, 0.02)
    last4 = rng.integers(0, 10_000, n)
    network = rng.choice(["visa", "mastercard"], n)
    horizon = pop.profile.history_days
    rows: list[Row] = []
    for j, i in enumerate(range(start, stop)):
        status = "expired" if expires_day[j] < horizon else ("blocked" if blocked[j] else "active")
        credit = bool(cards.is_credit[i])
        rows.append((
            i + 1, int(cards.account[i]) + 1, f"{last4[j]:04d}", "credit" if credit else "debit",
            str(network[j]), status, issued[j], expires[j], 3000 if credit else 1500,
        ))  # fmt: skip
    return rows


def loan_rows(pop: Population, seed: int) -> list[Row]:
    rng = rng_for(seed, "loans")
    genuine = np.flatnonzero(pop.customers.duplicate_of < 0)
    borrowers = genuine[rng.random(len(genuine)) < 0.15]
    n = len(borrowers)
    first_account = np.searchsorted(pop.accounts.customer, borrowers)
    product = rng.choice(len(ref.LOAN_PRODUCTS), n, p=ref.LOAN_WEIGHTS)
    principal = np.round(rng.lognormal(np.array(ref.LOAN_PRINCIPAL_MU)[product], 0.5), -2)
    term_days = np.array(ref.LOAN_TERM_MONTHS)[product] * 30
    start = rng.integers(-2_000, pop.profile.history_days, n)
    elapsed = np.clip((pop.profile.history_days - start) / term_days, 0.0, 1.0)
    base_rate = np.array([0.035, 0.06, 0.05, 0.045])[product]
    rate = np.round(base_rate + rng.normal(0, 0.008, n), 4).clip(0.005)
    dpd = rng.choice([0, 15, 45, 120], n, p=[0.93, 0.04, 0.02, 0.01]) * rng.random(n) * 2
    starts, maturities = days_to_str(start), days_to_str(start + term_days)
    rows: list[Row] = []
    for j in range(n):
        acc = int(first_account[j])
        days_past_due = int(dpd[j])
        status = "repaid" if elapsed[j] >= 1 else ("default" if days_past_due >= 90 else "active")
        outstanding = (
            0.0 if status == "repaid" else round(float(principal[j] * (1 - elapsed[j])), 2)
        )
        rows.append((
            j + 1, int(borrowers[j]) + 1, acc + 1, ref.LOAN_PRODUCTS[product[j]],
            float(principal[j]), ref.CURRENCIES[pop.accounts.currency[acc]], float(rate[j]),
            starts[j], maturities[j], outstanding, status,
            days_past_due if status != "repaid" else 0,
        ))  # fmt: skip
    return rows


def fx_rows(
    seed: int, day_lo: int, day_hi: int, previous: dict[str, float] | None = None
) -> list[Row]:
    """Daily EUR-based rates on weekdays only (downstream must forward-fill weekends)."""
    rates = dict(previous or dict(zip(ref.CURRENCIES[1:], ref.UNITS_PER_EUR[1:], strict=True)))
    rows: list[Row] = []
    for day, date_str in zip(
        range(day_lo, day_hi), days_to_str(np.arange(day_lo, day_hi)), strict=True
    ):
        rng = rng_for(seed, "fx", day)
        for quote in ref.CURRENCIES[1:]:
            rates[quote] *= float(np.exp(rng.normal(0, 0.004)))
        if _is_weekday(date_str):
            rows.extend((date_str, "EUR", q, round(rates[q], 6)) for q in ref.CURRENCIES[1:])
    return rows


def _is_weekday(date_str: str) -> bool:
    return bool(np.is_busday(np.datetime64(date_str, "D")))
