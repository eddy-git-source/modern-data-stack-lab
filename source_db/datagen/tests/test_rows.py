from datetime import date

from datalab_datagen import rows as r
from datalab_datagen.iban import is_valid_iban
from datalab_datagen.population import build_population
from datalab_datagen.profiles import PROFILES, VolumeProfile

TINY = PROFILES["T"]
WIDE = VolumeProfile("U", n_branches=10, n_customers=50_000, n_transactions=1)


def _column(rows: list[r.Row], columns: tuple[str, ...], name: str) -> list[object]:
    index = columns.index(name)
    return [row[index] for row in rows]


def test_chunks_cover_range_with_fixed_boundaries() -> None:
    assert list(r.chunks(250_001)) == [
        (0, 0, 100_000),
        (1, 100_000, 200_000),
        (2, 200_000, 250_001),
    ]


def test_customer_rows_are_deterministic() -> None:
    pop = build_population(TINY, 5)
    assert r.customer_rows(pop, 5, 0, 100) == r.customer_rows(pop, 5, 0, 100)


def test_customer_anomaly_rates_are_close_to_targets() -> None:
    pop = build_population(WIDE, 11)
    rows = [
        row for _, s, e in r.chunks(pop.customers.size) for row in r.customer_rows(pop, 11, s, e)
    ]
    emails = _column(rows, r.CUSTOMER_COLUMNS, "email")
    missing = sum(e is None for e in emails) / len(rows)
    malformed = sum(
        (isinstance(e, str) and e.count("@") != 1) or str(e).endswith("@") for e in emails
    )
    countries = _column(rows, r.CUSTOMER_COLUMNS, "country_code")
    bad_country = sum(c not in {"FR", "BE", "CH", "LU", "ES", "IT", "DE"} for c in countries)
    assert 0.001 < missing < 0.006
    assert 0.002 < malformed / len(rows) < 0.010
    assert 0.0005 < bad_country / len(rows) < 0.004


def test_duplicate_customers_share_email_with_different_casing() -> None:
    pop = build_population(WIDE, 11)
    dup = int(next(i for i, s in enumerate(pop.customers.duplicate_of) if s >= 0))
    src = int(pop.customers.duplicate_of[dup])
    rows = {
        row[0]: row
        for _, s, e in r.chunks(pop.customers.size)
        for row in r.customer_rows(pop, 11, s, e)
    }
    email_at = r.CUSTOMER_COLUMNS.index("email")
    dup_email, src_email = rows[dup + 1][email_at], rows[src + 1][email_at]
    if isinstance(dup_email, str) and isinstance(src_email, str) and "@" in src_email:
        assert dup_email.lower() == src_email.lower()
        assert dup_email != src_email


def test_account_ibans_are_mostly_valid() -> None:
    pop = build_population(WIDE, 2)
    rows = r.account_rows(pop, 2, 0, 50_000)
    ibans = _column(rows, r.ACCOUNT_COLUMNS, "iban")
    invalid = sum(not is_valid_iban(str(i)) for i in ibans) / len(ibans)
    assert 0.0002 < invalid < 0.003


def test_fx_rates_are_published_on_weekdays_only() -> None:
    rows = r.fx_rows(seed=1, day_lo=0, day_hi=14)
    dates = sorted({date.fromisoformat(str(row[0])) for row in rows})
    assert all(d.weekday() < 5 for d in dates)
    assert len(dates) == 10
    assert len(rows) == 10 * 4


def test_loans_reference_existing_customers_and_accounts() -> None:
    pop = build_population(TINY, 9)
    for row in r.loan_rows(pop, 9):
        customer_id, account_id = int(str(row[1])), int(str(row[2]))
        assert pop.accounts.customer[account_id - 1] == customer_id - 1
