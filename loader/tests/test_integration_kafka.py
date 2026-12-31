"""Loader against a real Kafka broker (`just kafka-up` locally, a service container in CI).

Each test uses its own topic and consumer group (unique names), so the development topic and
its committed offsets are never touched.
"""

import logging
import uuid
from datetime import date
from pathlib import Path

import pytest
from confluent_kafka import Consumer, TopicPartition

from datalab_datagen.stream import (
    StreamDefects,
    authorizations,
    ensure_topics,
    publish,
    to_messages,
)
from datalab_loader.config import KafkaTableConfig, LoaderConfig, LoadMode, TableConfig, load_config
from datalab_loader.destinations.duckdb import DuckDBDestination
from datalab_loader.runner import Runner, RunResult
from datalab_loader.sources.kafka import KafkaSource, bootstrap_servers, consumer_lag

pytestmark = pytest.mark.integration

REPO_CONFIG = Path(__file__).parents[1] / "config"
CARDS = [(1, 10), (2, 20), (3, 30), (4, 40)]
DAY = date(2025, 3, 1)
CLEAN = StreamDefects(duplicate_rate=0, malformed_rate=0)


@pytest.fixture
def table() -> TableConfig:
    """The repository table definition, on a fresh topic and consumer group."""
    suffix = uuid.uuid4().hex[:8]
    topic = f"test.authorizations.{suffix}"
    ensure_topics(bootstrap_servers(), {topic: 3, f"{topic}.dlq": 1})
    base = load_config(REPO_CONFIG).tables["card_authorizations"]
    kafka = KafkaTableConfig(dead_letter_topic=f"{topic}.dlq", max_messages=1_000_000)
    return base.model_copy(update={"name": f"auths_{suffix}", "source": topic, "kafka": kafka})


@pytest.fixture
def config(tmp_path: Path) -> LoaderConfig:
    base = load_config(REPO_CONFIG)
    destination = base.destination.model_copy(update={"path": tmp_path / "warehouse.duckdb"})
    return base.model_copy(update={"stage_dir": tmp_path / "stage", "destination": destination})


def _run(
    config: LoaderConfig, table: TableConfig, dest: DuckDBDestination | None = None
) -> RunResult:
    source = KafkaSource(bootstrap_servers(), poll_timeout=1.0, idle_polls=5)
    destination = dest or DuckDBDestination(config.destination.path)
    try:
        return Runner(config, source, destination).run(table, LoadMode.INCREMENTAL)
    finally:
        source.close()
        destination.close()


def _publish(
    table: TableConfig, count: int, defects: StreamDefects = CLEAN, schema_version: int = 1
) -> int:
    events = authorizations(CARDS, 7, DAY, count, schema_version=schema_version)
    batch = to_messages(events, 7, DAY, defects=defects)
    publish(batch.messages, bootstrap_servers(), table.source)
    return batch.malformed


def _query(config: LoaderConfig, sql: str) -> list[tuple[object, ...]]:
    dest = DuckDBDestination(config.destination.path)
    try:
        return dest._conn.execute(sql).fetchall()
    finally:
        dest.close()


def _count_messages(topic: str) -> int:
    consumer = Consumer({"bootstrap.servers": bootstrap_servers(), "group.id": "counter"})
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        total = 0
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            total += high - low
        return total
    finally:
        consumer.close()


def test_stream_is_loaded_once_and_unreadable_messages_go_to_the_dead_letter_topic(
    config: LoaderConfig, table: TableConfig
) -> None:
    defects = StreamDefects(duplicate_rate=0.02, malformed_rate=0.01)
    malformed = _publish(table, 2_000, defects)
    assert malformed > 0
    first = _run(config, table)
    assert first.rows_written == 2_000 - malformed  # duplicates removed, rejects excluded
    target = f"RAW.{table.target}"
    query = f"select count(distinct authorization_id) from {target}"  # noqa: S608
    assert _query(config, query) == [(2_000 - malformed,)]
    assert table.kafka is not None and table.kafka.dead_letter_topic is not None
    assert _count_messages(table.kafka.dead_letter_topic) >= malformed
    assert _run(config, table).rows_extracted == 0  # offsets committed: nothing re-read


def test_failed_load_commits_nothing_and_the_rerun_loads_everything_once(
    config: LoaderConfig, table: TableConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    _publish(table, 300)
    dest = DuckDBDestination(config.destination.path)

    def crash(*_: object) -> int:
        raise RuntimeError("warehouse unavailable")

    monkeypatch.setattr(dest, "load", crash)
    with pytest.raises(RuntimeError):
        _run(config, table, dest)
    monkeypatch.undo()
    rerun = _run(config, table)
    assert rerun.rows_extracted == 300
    assert rerun.rows_written == 300


def test_max_messages_splits_the_stream_into_micro_batches(
    config: LoaderConfig, table: TableConfig
) -> None:
    assert table.kafka is not None
    small = table.model_copy(update={"kafka": table.kafka.model_copy(update={"max_messages": 100})})
    _publish(small, 250)
    extracted = [_run(config, small).rows_extracted for _ in range(4)]
    assert sum(extracted) == 250 and extracted[-1] == 0
    assert all(n <= 100 for n in extracted)


def test_a_new_producer_field_is_kept_in_payload(
    config: LoaderConfig, table: TableConfig, caplog: pytest.LogCaptureFixture
) -> None:
    _publish(table, 50, schema_version=2)
    with caplog.at_level(logging.WARNING):
        assert _run(config, table).rows_written == 50
    assert any("undeclared fields" in r.getMessage() for r in caplog.records)
    query = f"select count(*) from RAW.{table.target} where payload like '%wallet%'"  # noqa: S608
    wallets = _query(config, query)
    assert wallets == [(50,)]


def test_consumer_lag_counts_messages_not_yet_loaded(
    config: LoaderConfig, table: TableConfig
) -> None:
    assert sum(consumer_lag(bootstrap_servers(), table).values()) == 0
    _publish(table, 500)
    lag = consumer_lag(bootstrap_servers(), table)
    assert sorted(lag) == [0, 1, 2] and sum(lag.values()) == _count_messages(table.source)
    _run(config, table)
    assert sum(consumer_lag(bootstrap_servers(), table).values()) == 0
