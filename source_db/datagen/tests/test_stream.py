import json
from datetime import date, datetime

from datalab_datagen.stream import StreamDefects, authorizations, count_late, to_messages

CARDS = [(1, 10), (2, 20), (3, 30)]
DAY = date(2025, 3, 1)


def test_events_are_deterministic_per_seed_day_and_part() -> None:
    first = authorizations(CARDS, 42, DAY, 500)
    assert first == authorizations(CARDS, 42, DAY, 500)
    assert first != authorizations(CARDS, 42, DAY, 500, part=1)
    assert first != authorizations(CARDS, 43, DAY, 500)
    assert len({e["authorization_id"] for e in first}) == 500


def test_events_follow_the_contract() -> None:
    events = authorizations(CARDS, 42, DAY, 2_000)
    for event in events:
        assert (event["card_id"], event["account_id"]) in CARDS
        ts = datetime.fromisoformat(str(event["event_ts"]))
        assert ts.tzinfo is not None
        assert str(event["amount"]).replace(".", "").isdigit()
        assert (event["status"] == "declined") == (event["decline_reason"] is not None)
        assert "wallet" not in event
    declined = sum(e["status"] == "declined" for e in events)
    assert 0.03 < declined / len(events) < 0.09
    assert count_late(events) > 0  # late events arrive out of order


def test_schema_version_2_adds_the_wallet_field() -> None:
    events = authorizations(CARDS, 42, DAY, 200, schema_version=2)
    assert all("wallet" in e and e["schema_version"] == 2 for e in events)


def test_messages_carry_duplicates_and_malformed_payloads() -> None:
    events = authorizations(CARDS, 42, DAY, 3_000)
    defects = StreamDefects(duplicate_rate=0.01, malformed_rate=0.01)
    batch = to_messages(events, 42, DAY, defects=defects)
    assert len(batch.messages) == len(events) + batch.duplicates
    assert batch.duplicates > 0 and batch.malformed > 0
    readable = 0
    for message in batch.messages:
        try:
            document = json.loads(message.value)
            readable += "card_id" in document and document["amount"] != "12,50 EUR"
        except json.JSONDecodeError:
            pass
    assert readable >= len(batch.messages) - 2 * batch.malformed  # a malformed one may be resent
    assert to_messages(events, 42, DAY, defects=defects) == batch  # deterministic too


def test_messages_are_keyed_by_card() -> None:
    events = authorizations(CARDS, 42, DAY, 50)
    batch = to_messages(events, 42, DAY, defects=StreamDefects(duplicate_rate=0, malformed_rate=0))
    assert [m.key for m in batch.messages] == [str(e["card_id"]) for e in events]
