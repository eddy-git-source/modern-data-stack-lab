import json
from datetime import datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from datalab_loader.config import ColumnConfig, TableConfig
from datalab_loader.sources.kafka import InvalidMessageError, parse_message, undeclared_fields

COLUMNS = (
    ColumnConfig(name="authorization_id", type="text", nullable=False),
    ColumnConfig(name="card_id", type="bigint", nullable=False),
    ColumnConfig(name="event_ts", type="timestamp with time zone", nullable=False),
    ColumnConfig(name="amount", type="numeric", precision=18, scale=2, nullable=False),
    ColumnConfig(name="decline_reason", type="text"),
)

VALID = {
    "authorization_id": "a-1",
    "card_id": 7,
    "event_ts": "2025-03-01T10:15:00+01:00",
    "amount": "12.50",
    "decline_reason": None,
    "wallet": "apple_pay",
}


def _encode(document: object) -> bytes:
    return json.dumps(document).encode()


def test_valid_message_becomes_a_typed_row_in_utc() -> None:
    row = parse_message(_encode(VALID), COLUMNS)
    assert row == {
        "authorization_id": "a-1",
        "card_id": 7,
        "event_ts": datetime(2025, 3, 1, 9, 15),  # converted to naive UTC
        "amount": Decimal("12.50"),
        "decline_reason": None,
    }


@pytest.mark.parametrize(
    "value,error",
    [
        (b'{"authorization_id": ', "not JSON"),
        (_encode([1, 2]), "JSON object"),
        (_encode({k: v for k, v in VALID.items() if k != "card_id"}), "missing required"),
        (_encode({**VALID, "amount": "12,50 EUR"}), "amount"),
        (_encode({**VALID, "amount": "12.505"}), "scale"),
        (_encode({**VALID, "card_id": "7"}), "integer"),
        (_encode({**VALID, "card_id": True}), "integer"),
        (_encode({**VALID, "event_ts": "2025-03-01T10:15:00"}), "time zone"),
        (_encode({**VALID, "event_ts": "yesterday"}), "event_ts"),
        (None, "tombstone"),
    ],
)
def test_invalid_messages_are_rejected_with_a_reason(value: bytes | None, error: str) -> None:
    with pytest.raises(InvalidMessageError, match=error):
        parse_message(value, COLUMNS)


def test_undeclared_fields_are_reported_not_rejected() -> None:
    assert undeclared_fields(_encode(VALID), COLUMNS) == {"wallet"}
    assert undeclared_fields(b"not json", COLUMNS) == set()


def _kafka_table(**overrides: object) -> dict[str, object]:
    return {
        "name": "auths",
        "source_type": "kafka",
        "source": "card.authorizations",
        "target": "AUTHS",
        "primary_key": ["authorization_id"],
        "mode": "incremental",
        "watermark_column": "event_ts",
        "columns": [c.model_dump() for c in COLUMNS],
        **overrides,
    }


def test_kafka_table_config_is_validated() -> None:
    assert TableConfig.model_validate(_kafka_table()).source == "card.authorizations"
    with pytest.raises(ValidationError, match="needs its columns"):
        TableConfig.model_validate(_kafka_table(columns=[]))
    with pytest.raises(ValidationError, match="declared column"):
        TableConfig.model_validate(_kafka_table(primary_key=["event_id"]))
    with pytest.raises(ValidationError, match="unsupported type"):
        TableConfig.model_validate(
            _kafka_table(
                columns=[*(c.model_dump() for c in COLUMNS), {"name": "x", "type": "money"}]
            )
        )
    with pytest.raises(ValidationError, match="only apply to kafka"):
        TableConfig.model_validate(
            _kafka_table(source_type="postgres", source="bank.auths", watermark_column=None)
        )
