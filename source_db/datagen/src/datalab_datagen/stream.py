"""Card authorization stream: deterministic events published to Kafka (ADR 0008).

`authorizations()` is pure (seed + day + part -> events). `to_messages()` adds the stream
defects that only exist in transit (re-sent duplicates, malformed payloads); `publish()`
writes them to Kafka, keyed by card so that the events of one card stay ordered.
"""

import json
import os
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

import numpy as np
import numpy.typing as npt
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic  # documented as confluent_kafka.admin.NewTopic

from datalab_datagen.db import Connection
from datalab_datagen.reference import MERCHANTS
from datalab_datagen.rng import rng_for

TOPIC = "card.authorizations"  # dead-letter topic: "<topic>.dlq"
PARTITIONS = 3

ENTRY_MODES = ("contactless", "chip", "ecommerce", "magstripe")
ENTRY_MODE_WEIGHTS = (0.55, 0.30, 0.13, 0.02)
COUNTRIES = ("FR", "DE", "ES", "IT", "GB", "US")
COUNTRY_WEIGHTS = (0.86, 0.04, 0.04, 0.03, 0.02, 0.01)
COUNTRY_CURRENCY = {"GB": "GBP", "US": "USD"}  # others: EUR
DECLINE_REASONS = ("insufficient_funds", "suspected_fraud", "expired_card", "invalid_pin")
DECLINE_WEIGHTS = (0.55, 0.20, 0.10, 0.15)
WALLETS = (None, "apple_pay", "google_pay")
WALLET_WEIGHTS = (0.6, 0.25, 0.15)


@dataclass(frozen=True)
class StreamDefects:
    decline_rate: float = 0.06
    late_rate: float = 0.02  # event time 30 min to 6 h before its position in the stream
    duplicate_rate: float = 0.005  # the same message sent twice (at-least-once upstream)
    malformed_rate: float = 0.001  # unreadable or invalid payloads -> dead-letter topic


DEFECTS = StreamDefects()

Event = dict[str, object]


@dataclass(frozen=True)
class Message:
    key: str
    value: bytes


@dataclass(frozen=True)
class MessageBatch:
    messages: list[Message]
    duplicates: int
    malformed: int


def active_cards(conn: Connection) -> list[tuple[int, int]]:
    rows = conn.execute(
        "select card_id, account_id from bank.cards where status = 'active' order by card_id"
    ).fetchall()
    return [(int(str(c)), int(str(a))) for c, a in rows]


def _choice(rng: np.random.Generator, weights: Sequence[float], n: int) -> npt.NDArray[np.int64]:
    """Indexes drawn with the given weights."""
    p = np.asarray(weights, dtype=np.float64)
    return np.asarray(rng.choice(len(weights), size=n, p=p / p.sum()), dtype=np.int64)


def authorizations(
    cards: Sequence[tuple[int, int]],
    seed: int,
    day: date,
    count: int,
    *,
    part: int = 0,
    schema_version: int = 1,
    defects: StreamDefects = DEFECTS,
) -> list[Event]:
    """`count` authorizations of `day`, in stream order (late events are out of order)."""
    if not cards:
        raise ValueError("no active card in the source: run `just seed` first")
    rng = rng_for(seed, "authorizations", day.toordinal(), part)
    card_idx = rng.integers(0, len(cards), count)
    seconds = np.sort(rng.integers(0, 86_400, count))
    late = rng.random(count) < defects.late_rate
    late_shift = rng.integers(1_800, 6 * 3_600, count)
    merchant = rng.integers(0, len(MERCHANTS), count)
    noise = rng.standard_normal(count)
    entry = _choice(rng, ENTRY_MODE_WEIGHTS, count)
    country = _choice(rng, COUNTRY_WEIGHTS, count)
    declined = rng.random(count) < defects.decline_rate
    reason = _choice(rng, DECLINE_WEIGHTS, count)
    wallet = _choice(rng, WALLET_WEIGHTS, count)
    ids = rng.bytes(16 * count)
    midnight = datetime.combine(day, time(), tzinfo=UTC)

    events: list[Event] = []
    for i in range(count):
        card_id, account_id = cards[int(card_idx[i])]
        name, category, mu, sigma = MERCHANTS[int(merchant[i])]
        offset = int(seconds[i]) - (int(late_shift[i]) if late[i] else 0)
        country_code = COUNTRIES[int(country[i])]
        event: Event = {
            "schema_version": schema_version,
            "authorization_id": str(uuid.UUID(bytes=ids[16 * i : 16 * i + 16], version=4)),
            "card_id": card_id,
            "account_id": account_id,
            "event_ts": (midnight + timedelta(seconds=offset)).isoformat(),
            "amount": f"{float(np.exp(mu + sigma * noise[i])):.2f}",
            "currency": COUNTRY_CURRENCY.get(country_code, "EUR"),
            "merchant_name": name,
            "merchant_category": category,
            "merchant_country": country_code,
            "entry_mode": "ecommerce"
            if category == "online_retail"
            else ENTRY_MODES[int(entry[i])],
            "status": "declined" if declined[i] else "approved",
            "decline_reason": DECLINE_REASONS[int(reason[i])] if declined[i] else None,
        }
        if schema_version >= 2:
            event["wallet"] = WALLETS[int(wallet[i])]
        events.append(event)
    return events


def to_messages(
    events: Sequence[Event],
    seed: int,
    day: date,
    *,
    part: int = 0,
    defects: StreamDefects = DEFECTS,
) -> MessageBatch:
    """Serialise events; re-send some (duplicates) and corrupt a few (malformed)."""
    rng = rng_for(seed, "authorization-messages", day.toordinal(), part)
    duplicated = rng.random(len(events)) < defects.duplicate_rate
    malformed = rng.random(len(events)) < defects.malformed_rate
    delay = rng.integers(1, 50, len(events))
    kind = rng.integers(0, 3, len(events))
    messages: list[Message] = []
    pending: list[tuple[int, Message]] = []  # (send at index, duplicate)
    for i, event in enumerate(events):
        key = str(event["card_id"])
        message = Message(key, _corrupt(event, int(kind[i])) if malformed[i] else _encode(event))
        messages.append(message)
        if duplicated[i]:
            pending.append((i + int(delay[i]), message))
        messages.extend(m for at, m in pending if at == i)
    messages.extend(m for at, m in pending if at >= len(events))
    return MessageBatch(messages, int(duplicated.sum()), int(malformed.sum()))


def _encode(event: Event) -> bytes:
    return json.dumps(event, separators=(",", ":")).encode()


def _corrupt(event: Event, kind: int) -> bytes:
    if kind == 0:
        return _encode(event)[:25]  # truncated JSON
    if kind == 1:
        return _encode({k: v for k, v in event.items() if k != "card_id"})  # missing field
    return _encode({**event, "amount": "12,50 EUR"})  # wrong type


def bootstrap_servers() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


def ensure_topics(servers: str, topics: dict[str, int]) -> list[str]:
    """Create missing topics (name -> partitions); return the ones created."""
    admin = AdminClient({"bootstrap.servers": servers})
    existing = set(admin.list_topics(timeout=10).topics)
    missing = [NewTopic(name, num_partitions=n, replication_factor=1)
               for name, n in topics.items() if name not in existing]  # fmt: skip
    for future in admin.create_topics(missing).values() if missing else []:
        future.result()
    return [t.topic for t in missing]


def publish(messages: Sequence[Message], servers: str, topic: str = TOPIC) -> int:
    """Send messages in order; idempotent producer, so broker-side retries add no duplicate."""
    producer = Producer(
        {
            "bootstrap.servers": servers,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
            "compression.type": "zstd",
        }
    )
    errors: list[str] = []

    def on_delivery(err: object, _msg: object) -> None:
        if err is not None:
            errors.append(str(err))

    for message in messages:
        while True:
            try:
                producer.produce(
                    topic, key=message.key, value=message.value, on_delivery=on_delivery
                )
                break
            except BufferError:  # local queue full: let it drain
                producer.poll(0.5)
        producer.poll(0)
    remaining = producer.flush(60)
    if errors or remaining:
        raise KafkaException(f"{len(errors)} delivery errors, {remaining} messages not delivered")
    return len(messages)


def stream_day(
    conn: Connection,
    seed: int,
    day: date,
    count: int,
    *,
    part: int = 0,
    schema_version: int = 1,
    servers: str | None = None,
    topic: str = TOPIC,
) -> dict[str, object]:
    servers = servers or bootstrap_servers()
    ensure_topics(servers, {topic: PARTITIONS, f"{topic}.dlq": 1})
    events = authorizations(active_cards(conn), seed, day, count, part=part,
                            schema_version=schema_version)  # fmt: skip
    batch = to_messages(events, seed, day, part=part)
    publish(batch.messages, servers, topic)
    return {
        "day": day.isoformat(),
        "events": len(events),
        "messages": len(batch.messages),
        "duplicates": batch.duplicates,
        "malformed": batch.malformed,
        "late": count_late(events),
        "declined": sum(e["status"] == "declined" for e in events),
    }


def count_late(events: Sequence[Event]) -> int:
    """Events whose time is earlier than an event already sent (out of order)."""
    late, latest = 0, ""
    for event in events:
        ts = str(event["event_ts"])
        late += ts < latest
        latest = max(latest, ts)
    return late
