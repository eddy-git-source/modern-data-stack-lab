import pytest

from datalab_datagen.anomalies import corrupt_iban
from datalab_datagen.iban import french_iban, is_valid_iban, rib_key


@pytest.mark.parametrize(
    "iban",
    ["GB82WEST12345698765432", "FR7630006000011234567890189", "GB82 WEST 1234 5698 7654 32"],
)
def test_published_example_ibans_are_valid(iban: str) -> None:
    assert is_valid_iban(iban)


def test_rib_key_matches_published_french_example() -> None:
    assert rib_key(30006, 1, 12345678901) == 89


def test_generated_french_iban_is_valid_and_well_formed() -> None:
    iban = french_iban(99_001, 12, 345)
    assert iban.startswith("FR")
    assert len(iban) == 27
    assert is_valid_iban(iban)


def test_corrupted_iban_fails_validation() -> None:
    assert not is_valid_iban(corrupt_iban(french_iban(99_001, 12, 345)))


@pytest.mark.parametrize("value", ["", "FR76", "FR76-3000", "not an iban"])
def test_malformed_values_are_invalid(value: str) -> None:
    assert not is_valid_iban(value)
