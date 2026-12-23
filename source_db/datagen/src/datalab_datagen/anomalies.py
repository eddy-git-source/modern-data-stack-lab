"""Deliberate data-quality defects, injected at fixed rates so downstream tests can catch them."""

from dataclasses import dataclass

import numpy as np
import numpy.typing as npt


@dataclass(frozen=True)
class AnomalyRates:
    duplicate_customer: float = 0.003
    invalid_email: float = 0.005
    missing_email: float = 0.003
    invalid_country: float = 0.002
    invalid_birth_date: float = 0.002
    invalid_iban: float = 0.001
    invalid_currency: float = 0.001
    zero_amount: float = 0.0005
    missing_merchant_category: float = 0.001
    duplicate_transaction: float = 0.002
    late_transaction: float = 0.03


RATES = AnomalyRates()

INVALID_COUNTRIES = ("FRA", "fr", "France", "")
INVALID_CURRENCIES = ("eur", "EURO", "XXX", "")
INVALID_BIRTH_DATES = ("1900-01-01", "2099-12-31")


def mask(rng: np.random.Generator, size: int, rate: float) -> npt.NDArray[np.bool_]:
    return rng.random(size) < rate


def corrupt_email(email: str, variant: int) -> str:
    if variant == 0:
        return email.replace("@", "")
    if variant == 1:
        return email.replace("@", "@@")
    return email.split("@")[0] + "@"


def corrupt_iban(iban: str) -> str:
    check = int(iban[2:4])
    return f"{iban[:2]}{(check + 1) % 100:02d}{iban[4:]}"
