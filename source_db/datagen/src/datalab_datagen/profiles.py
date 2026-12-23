"""Volume profiles: S for CI, M for development, L for benchmarks (T is for tests only)."""

from dataclasses import dataclass
from datetime import date

START_DATE = date(2025, 1, 1)


@dataclass(frozen=True)
class VolumeProfile:
    name: str
    n_branches: int
    n_customers: int
    n_transactions: int
    history_days: int = 365

    @property
    def daily_transactions(self) -> int:
        return max(1, self.n_transactions // self.history_days)


PROFILES: dict[str, VolumeProfile] = {
    "T": VolumeProfile("T", n_branches=5, n_customers=200, n_transactions=5_000, history_days=60),
    "S": VolumeProfile("S", n_branches=20, n_customers=2_000, n_transactions=100_000),
    "M": VolumeProfile("M", n_branches=50, n_customers=100_000, n_transactions=5_000_000),
    "L": VolumeProfile("L", n_branches=200, n_customers=1_000_000, n_transactions=50_000_000),
}


def get_profile(name: str) -> VolumeProfile:
    try:
        return PROFILES[name.upper()]
    except KeyError:
        raise ValueError(
            f"unknown size profile {name!r}, expected one of {sorted(PROFILES)}"
        ) from None
