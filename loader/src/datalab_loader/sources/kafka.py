"""Kafka source: micro-batches of JSON messages validated against the YAML contract (ADR 0008).

Delivery is at least once: offsets are committed in `acknowledge()`, after the load succeeded.
A crash before that re-reads the same messages, which the idempotent load ignores.
"""

import json
import logging
import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation

import pyarrow as pa
from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition

from datalab_loader.columns import Column, arrow_schema
from datalab_loader.config import ColumnConfig, TableConfig
from datalab_loader.sources.base import ExtractWindow

log = logging.getLogger(__name__)

# Added to every Kafka row, after the declared columns.
KAFKA_COLUMNS = [
    Column("kafka_partition", "integer"),
    Column("kafka_offset", "bigint"),
    Column("kafka_timestamp", "timestamp without time zone"),
    Column("payload", "text"),  # the original message: nothing is lost before it is declared
]


class InvalidMessageError(ValueError):
    pass


# --- parsing (pure, unit-tested) -------------------------------------------------------------


def _integer(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidMessageError(f"expected an integer, got {value!r}")
    return value


def _decimal(column: ColumnConfig) -> Callable[[object], Decimal]:
    def convert(value: object) -> Decimal:
        if isinstance(value, bool) or not isinstance(value, str | int):
            raise InvalidMessageError(f"expected a decimal string, got {value!r}")
        try:
            number = Decimal(str(value))
        except InvalidOperation:
            raise InvalidMessageError(f"not a decimal: {value!r}") from None
        exponent = number.as_tuple().exponent
        if not number.is_finite() or (
            isinstance(exponent, int) and -exponent > (column.scale or 0)
        ):
            raise InvalidMessageError(f"{value!r} does not fit numeric scale {column.scale}")
        return number

    return convert


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise InvalidMessageError(f"expected a string, got {value!r}")
    return value


def _timestamp_tz(value: object) -> datetime:
    parsed = datetime.fromisoformat(_text(value))
    if parsed.tzinfo is None:
        raise InvalidMessageError(f"timestamp without time zone: {value!r}")
    return parsed.astimezone(UTC).replace(tzinfo=None)  # RAW: naive UTC (ADR 0006)


def _converter(column: ColumnConfig) -> Callable[[object], object]:
    kind = column.type
    if kind in {"smallint", "integer", "bigint"}:
        return _integer
    if kind == "numeric":
        return _decimal(column)
    if kind in {"text", "character varying", "character"}:
        return _text
    if kind == "timestamp with time zone":
        return _timestamp_tz
    if kind == "timestamp without time zone":
        return lambda v: datetime.fromisoformat(_text(v))
    if kind == "date":
        return lambda v: date.fromisoformat(_text(v))
    if kind == "boolean":
        return lambda v: v if isinstance(v, bool) else _fail(v, "a boolean")
    if kind in {"double precision", "real"}:
        return lambda v: float(v) if isinstance(v, int | float) else _fail(v, "a number")
    if kind in {"json", "jsonb"}:
        return lambda v: json.dumps(v)
    raise InvalidMessageError(f"{column.name}: unsupported type {kind!r}")


def _fail(value: object, expected: str) -> object:
    raise InvalidMessageError(f"expected {expected}, got {value!r}")


def parse_message(value: bytes | None, columns: tuple[ColumnConfig, ...]) -> dict[str, object]:
    """Decode one JSON message into a row of the declared columns, or raise InvalidMessageError.

    Fields that are not declared are ignored here (they stay in `payload`).
    """
    if value is None:
        raise InvalidMessageError("empty message (tombstone)")
    try:
        document = json.loads(value)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidMessageError(f"not JSON: {exc}") from None
    if not isinstance(document, dict):
        raise InvalidMessageError("expected a JSON object")
    row: dict[str, object] = {}
    for column in columns:
        raw = document.get(column.name)
        if raw is None:
            if not column.nullable:
                raise InvalidMessageError(f"missing required field {column.name!r}")
            row[column.name] = None
            continue
        try:
            row[column.name] = _converter(column)(raw)
        except InvalidMessageError as exc:
            raise InvalidMessageError(f"{column.name}: {exc}") from None
        except ValueError as exc:
            raise InvalidMessageError(f"{column.name}: {exc}") from None
    return row


def undeclared_fields(value: bytes | None, columns: tuple[ColumnConfig, ...]) -> set[str]:
    try:
        document = json.loads(value or b"{}")
    except (UnicodeDecodeError, json.JSONDecodeError):
        return set()
    declared = {c.name for c in columns}
    return set(document) - declared if isinstance(document, dict) else set()


# --- consumer ---------------------------------------------------------------------------------


@dataclass
class _Pending:
    """What a run consumed and must commit once the load succeeded."""

    consumer: Consumer
    topic: str
    offsets: dict[int, int] = field(default_factory=dict)
    dead_letter: Producer | None = None


def bootstrap_servers() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


def group_id(table: TableConfig) -> str:
    """One consumer group per table: its committed offsets are the table's load position."""
    return f"datalab-loader.{table.name}"


def consumer_lag(servers: str, table: TableConfig, timeout: float = 10.0) -> dict[int, int]:
    """Messages not yet loaded, per partition: end of the partition minus the committed offset.

    A partition never committed counts from its first retained message.
    """
    consumer = Consumer({"bootstrap.servers": servers, "group.id": group_id(table)})
    try:
        metadata = consumer.list_topics(table.source, timeout=timeout).topics.get(table.source)
        if metadata is None or metadata.error is not None:
            raise LookupError(f"topic {table.source} not found")
        partitions = [TopicPartition(table.source, p) for p in sorted(metadata.partitions)]
        lag: dict[int, int] = {}
        for tp in consumer.committed(partitions, timeout=timeout):
            low, high = consumer.get_watermark_offsets(tp, timeout=timeout)
            start = tp.offset if tp.offset >= 0 else low
            lag[tp.partition] = max(high - start, 0)
        return lag
    finally:
        consumer.close()


class KafkaSource:
    transient_errors: tuple[type[BaseException], ...] = (KafkaException,)

    def __init__(self, servers: str, poll_timeout: float = 1.0, idle_polls: int = 5) -> None:
        self._servers = servers
        self._poll_timeout = poll_timeout
        self._idle_polls = idle_polls
        self._pending: _Pending | None = None

    @classmethod
    def from_env(cls) -> "KafkaSource":
        return cls(bootstrap_servers())

    def columns(self, table: TableConfig) -> list[Column]:
        return [c.to_column() for c in table.columns] + KAFKA_COLUMNS

    def now(self) -> datetime:
        return datetime.now(UTC).replace(tzinfo=None)

    def count(self, table: TableConfig) -> int | None:
        """A topic has no row count to compare with (retention, duplicates): no check."""
        return None

    def read_batches(
        self, table: TableConfig, columns: list[Column], window: ExtractWindow, batch_size: int
    ) -> Iterator[pa.RecordBatch]:
        """Consume from the committed offsets up to the end observed at start (or max_messages).

        The watermark window does not apply: Kafka offsets are the position.
        """
        self._release()
        consumer = Consumer(
            {
                "bootstrap.servers": self._servers,
                "group.id": group_id(table),
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        pending = self._pending = _Pending(consumer, table.source)
        end = self._assign(consumer, table.source, pending)
        schema = arrow_schema(columns)
        limit = table.kafka.max_messages if table.kafka else 1_000_000
        rows: list[dict[str, object]] = []
        consumed = rejected = idle = 0
        drift: set[str] = set()
        while end and consumed < limit:
            message = consumer.poll(self._poll_timeout)
            if message is None:
                idle += 1
                if idle >= self._idle_polls:
                    log.warning("stopped before the end of the topic", extra={"fields": {
                        "table": table.name, "partitions_left": sorted(end)}})  # fmt: skip
                    break
                continue
            idle = 0
            error = message.error()
            if error is not None:
                raise KafkaException(error)
            partition, offset = int(message.partition() or 0), int(message.offset() or 0)
            pending.offsets[partition] = offset + 1
            consumed += 1
            if offset + 1 >= end.get(partition, 0):
                end.pop(partition, None)
            try:
                rows.append(self._row(message, table, partition, offset))
                drift |= undeclared_fields(message.value(), table.columns)
            except InvalidMessageError as exc:
                rejected += 1
                self._dead_letter(table, message, str(exc))
            if len(rows) >= batch_size:
                yield pa.RecordBatch.from_pylist(rows, schema=schema)
                rows = []
        if rows:
            yield pa.RecordBatch.from_pylist(rows, schema=schema)
        fields = {"table": table.name, "consumed": consumed, "rejected": rejected}
        log.info("kafka batch consumed", extra={"fields": fields})
        if drift:
            drift_fields = {"table": table.name, "fields": sorted(drift)}
            log.warning("undeclared fields (kept in payload)", extra={"fields": drift_fields})

    def _assign(self, consumer: Consumer, topic: str, pending: _Pending) -> dict[int, int]:
        """Assign every partition at its committed offset; return partition -> end offset."""
        metadata = consumer.list_topics(topic, timeout=10).topics.get(topic)
        if metadata is None or metadata.error is not None:
            raise LookupError(f"topic {topic} not found")
        partitions = [TopicPartition(topic, p) for p in sorted(metadata.partitions)]
        end: dict[int, int] = {}
        assignment = []
        for tp in consumer.committed(partitions, timeout=10):
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, tp.partition), 10)
            start = tp.offset if tp.offset >= 0 else low
            pending.offsets[tp.partition] = start
            if start < high:
                end[tp.partition] = high
                assignment.append(TopicPartition(topic, tp.partition, start))
        consumer.assign(assignment)
        return end

    def _row(
        self, message: Message, table: TableConfig, partition: int, offset: int
    ) -> dict[str, object]:
        value = message.value()
        row = parse_message(value, table.columns)
        _, millis = message.timestamp()
        row["kafka_partition"] = partition
        row["kafka_offset"] = offset
        row["kafka_timestamp"] = datetime.fromtimestamp(millis / 1000, UTC).replace(tzinfo=None)
        row["payload"] = value.decode() if value is not None else None
        return row

    def _dead_letter(self, table: TableConfig, message: Message, reason: str) -> None:
        topic = table.kafka.dead_letter_topic if table.kafka else None
        if topic is None:
            raise InvalidMessageError(f"{table.name}: {reason} (no dead-letter topic configured)")
        pending = self._pending
        assert pending is not None  # noqa: S101 - set by read_batches
        if pending.dead_letter is None:
            pending.dead_letter = Producer({"bootstrap.servers": self._servers, "acks": "all"})
        pending.dead_letter.produce(
            topic,
            key=message.key(),
            value=message.value(),
            headers={
                "error": reason.encode(),
                "source_topic": table.source.encode(),
                "source_partition": str(message.partition()).encode(),
                "source_offset": str(message.offset()).encode(),
            },
        )
        pending.dead_letter.poll(0)

    def acknowledge(self, table: TableConfig) -> None:
        """Commit what was consumed: called only after the load succeeded."""
        pending = self._pending
        if pending is None:
            return
        if pending.dead_letter is not None and pending.dead_letter.flush(30):
            raise KafkaException("dead-letter messages not delivered: offsets not committed")
        offsets = [TopicPartition(pending.topic, p, o) for p, o in sorted(pending.offsets.items())]
        if offsets:
            pending.consumer.commit(offsets=offsets, asynchronous=False)
        self._release()

    def _release(self) -> None:
        if self._pending is not None:
            self._pending.consumer.close()
            self._pending = None

    def close(self) -> None:
        self._release()
