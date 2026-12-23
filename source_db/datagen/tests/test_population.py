import numpy as np

from datalab_datagen.population import build_population
from datalab_datagen.profiles import PROFILES, VolumeProfile, get_profile
from datalab_datagen.rng import rng_for

TINY = PROFILES["T"]


def test_rng_streams_are_reproducible_and_independent() -> None:
    assert rng_for(42, "a", 1).random() == rng_for(42, "a", 1).random()
    assert rng_for(42, "a", 1).random() != rng_for(42, "a", 2).random()
    assert rng_for(42, "a").random() != rng_for(43, "a").random()


def test_profiles_have_expected_transaction_volumes() -> None:
    assert get_profile("s").n_transactions == 100_000
    assert get_profile("M").n_transactions == 5_000_000
    assert get_profile("L").n_transactions == 50_000_000


def test_same_seed_gives_identical_population() -> None:
    first, second = build_population(TINY, 7), build_population(TINY, 7)
    assert np.array_equal(first.customers.last_name, second.customers.last_name)
    assert np.array_equal(first.accounts.currency, second.accounts.currency)
    assert np.array_equal(first.cards.account, second.cards.account)


def test_different_seed_gives_different_population() -> None:
    first, second = build_population(TINY, 7), build_population(TINY, 8)
    assert not np.array_equal(first.customers.last_name, second.customers.last_name)


def test_duplicate_customers_copy_identity_of_their_source() -> None:
    pop = build_population(VolumeProfile("U", 5, 20_000, 1), seed=1)
    dup = np.flatnonzero(pop.customers.duplicate_of >= 0)
    src = pop.customers.duplicate_of[dup]
    assert 20 < len(dup) < 120  # 0.3 % of 20 000 = 60 expected
    assert np.array_equal(pop.customers.first_name[dup], pop.customers.first_name[src])
    assert np.array_equal(pop.customers.birth_days[dup], pop.customers.birth_days[src])


def test_accounts_are_grouped_by_customer_and_cards_by_account() -> None:
    pop = build_population(TINY, 3)
    assert np.all(np.diff(pop.accounts.customer) >= 0)
    assert np.all(np.diff(pop.cards.account) >= 0)
    assert set(np.unique(pop.accounts.customer)) == set(range(pop.customers.size))


def test_account_view_points_to_each_accounts_first_card() -> None:
    pop = build_population(TINY, 3)
    view = pop.account_view()
    for account_index in np.unique(pop.cards.account)[:50]:
        first_card_index = int(np.flatnonzero(pop.cards.account == account_index)[0])
        assert view.card_id[account_index] == first_card_index + 1
    assert np.isclose(view.weight.sum(), 1.0)
