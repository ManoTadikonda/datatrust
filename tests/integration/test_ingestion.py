"""The ingestion pipeline against a real PostgreSQL.

The unit suite proves the pipeline's logic using an in-memory store. These
tests prove the same behaviour survives contact with the actual schema —
constraints, triggers, JSONB columns and all.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest

from datatrust.config import Profile, Settings
from datatrust.contracts.base import EventType
from datatrust.ingestion import MemoryBroker
from datatrust.ingestion.pipeline import IngestionPipeline
from datatrust.simulation import EventGenerator, GeneratorConfig
from datatrust.storage.models import FailureCategory
from datatrust.storage.repository import PostgresRepository

psycopg = pytest.importorskip("psycopg")

pytestmark = [pytest.mark.integration]

TOPIC = "datatrust.orders"


@pytest.fixture
def settings(migrated: str) -> Settings:
    return Settings(profile=Profile.DOCKER, pg_password="unused", kafka_batch_size=100)


@pytest.fixture
def repository(migrated: str) -> Any:
    repo = PostgresRepository(dsn=migrated)
    yield repo
    repo.close()


@pytest.fixture
def clean(repository: Any) -> Any:
    """Truncate ingestion tables so each test starts from a known state.

    raw_events is append-only by trigger, so DELETE is impossible and TRUNCATE
    is the only way to reset it — which is itself a check that the trigger
    protects rows rather than the table.
    """
    connection = repository.connect()
    with connection.cursor() as cursor:
        cursor.execute(
            "TRUNCATE datatrust.raw_events, datatrust.quarantine, "
            "datatrust.processing_batches, datatrust.offset_checkpoints CASCADE"
        )
    connection.commit()
    return repository


def _orders(count: int, seed: int = 31) -> list[Any]:
    generator = EventGenerator(GeneratorConfig(seed=seed))
    orders = [e for e in generator.generate(count * 12) if e.event_type is EventType.ORDER]
    assert len(orders) >= count
    return orders[:count]


def _pipeline(broker: MemoryBroker, repo: Any, settings: Settings, group: str) -> Any:
    consumer = broker.consumer(group)
    consumer.subscribe([TOPIC])
    return IngestionPipeline(
        consumer=consumer,
        repository=repo,
        topic=TOPIC,
        consumer_group=group,
        settings=settings,
    ), consumer


@pytest.fixture
def broker() -> MemoryBroker:
    broker = MemoryBroker()
    broker.create_topics([TOPIC], partitions=2)
    return broker


class TestDurableIngestion:
    def test_events_land_in_raw_events(self, broker, clean, settings) -> None:
        envelopes = _orders(40)
        producer = broker.producer()
        for envelope in envelopes:
            producer.send(
                TOPIC, envelope.model_dump_json().encode(), key=envelope.entity_id.encode()
            )

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, _ = _pipeline(broker, clean, settings, group)
        outcomes = pipeline.run()

        assert sum(o.accepted_count for o in outcomes) == 40
        connection = clean.connect()
        with connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM datatrust.raw_events")
            assert cursor.fetchone()[0] == 40

    def test_payload_round_trips_through_jsonb(self, broker, clean, settings) -> None:
        envelope = _orders(1)[0]
        broker.producer().send(TOPIC, envelope.model_dump_json().encode(), key=b"k")

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, _ = _pipeline(broker, clean, settings, group)
        pipeline.run_once()

        connection = clean.connect()
        with connection.cursor() as cursor:
            cursor.execute("SELECT payload, event_type, schema_version FROM datatrust.raw_events")
            payload, event_type, version = cursor.fetchone()
        assert payload["order_id"] == envelope.payload["order_id"]
        assert event_type == "orders"
        assert version == envelope.schema_version

    def test_kafka_coordinates_are_recorded(self, broker, clean, settings) -> None:
        """Recovery replays an offset range, so the coordinates must survive."""
        for envelope in _orders(5):
            broker.producer().send(TOPIC, envelope.model_dump_json().encode(), key=b"k")

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, _ = _pipeline(broker, clean, settings, group)
        pipeline.run_once()

        connection = clean.connect()
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT kafka_topic, kafka_partition, kafka_offset FROM datatrust.raw_events"
            )
            rows = cursor.fetchall()
        assert all(row[0] == TOPIC and row[1] is not None and row[2] is not None for row in rows)

    def test_batch_row_is_written_and_balanced(self, broker, clean, settings) -> None:
        for envelope in _orders(12):
            broker.producer().send(TOPIC, envelope.model_dump_json().encode(), key=b"k")

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, _ = _pipeline(broker, clean, settings, group)
        outcome = pipeline.run_once()

        connection = clean.connect()
        stored = clean.batch(connection, outcome.batch_id)
        assert stored["status"] == "COMMITTED"
        assert (
            stored["accepted_count"] + stored["quarantined_count"] + stored["duplicate_count"]
            == stored["record_count"]
        )

    def test_offset_checkpoint_is_persisted(self, broker, clean, settings) -> None:
        for envelope in _orders(8):
            broker.producer().send(TOPIC, envelope.model_dump_json().encode(), key=b"k")

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, _ = _pipeline(broker, clean, settings, group)
        pipeline.run_once()

        connection = clean.connect()
        durable = clean.durable_offsets(connection, consumer_group=group, topic=TOPIC)
        assert sum(durable.values()) == 8


class TestIdempotencyAgainstTheRealConstraint:
    def test_replay_does_not_duplicate_rows(self, broker, clean, settings) -> None:
        """The unique index, not application logic, is what makes this safe."""
        envelopes = _orders(25)
        for envelope in envelopes:
            broker.producer().send(TOPIC, envelope.model_dump_json().encode(), key=b"k")

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, consumer = _pipeline(broker, clean, settings, group)
        pipeline.run()

        # Redeliver everything, as a crashed-before-commit consumer would.
        consumer.commit(dict.fromkeys(consumer.assignment(), 0))
        consumer.seek_to_committed()
        replayed = pipeline.run()

        assert sum(o.duplicate_count for o in replayed) == 25
        assert sum(o.accepted_count for o in replayed) == 0

        connection = clean.connect()
        with connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM datatrust.raw_events")
            assert cursor.fetchone()[0] == 25


class TestQuarantineAgainstTheRealSchema:
    def test_bad_payload_lands_in_quarantine_with_jsonb_evidence(
        self, broker, clean, settings
    ) -> None:
        envelope = _orders(1)[0]
        document = json.loads(envelope.model_dump_json())
        del document["payload"]["customer_id"]
        broker.producer().send(TOPIC, json.dumps(document).encode(), key=b"k")

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, _ = _pipeline(broker, clean, settings, group)
        outcome = pipeline.run_once()
        assert outcome.quarantined_count == 1

        connection = clean.connect()
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT failure_category, evidence, raw_payload FROM datatrust.quarantine"
            )
            category, evidence, raw_payload = cursor.fetchone()

        assert category == FailureCategory.MISSING_REQUIRED_FIELD.value
        assert isinstance(evidence, list) and evidence
        assert any(item["field_path"] == "customer_id" for item in evidence)
        assert "order_id" in raw_payload

    def test_unparseable_bytes_are_stored_verbatim(self, broker, clean, settings) -> None:
        broker.producer().send(TOPIC, b"{definitely not json", key=b"k")

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, _ = _pipeline(broker, clean, settings, group)
        pipeline.run_once()

        connection = clean.connect()
        with connection.cursor() as cursor:
            cursor.execute("SELECT raw_payload, parsed_payload FROM datatrust.quarantine")
            raw_payload, parsed = cursor.fetchone()
        assert raw_payload == "{definitely not json"
        assert parsed is None

    def test_quarantined_events_are_absent_from_raw_events(self, broker, clean, settings) -> None:
        broker.producer().send(TOPIC, b"{bad", key=b"k")
        for envelope in _orders(4):
            broker.producer().send(TOPIC, envelope.model_dump_json().encode(), key=b"k")

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, _ = _pipeline(broker, clean, settings, group)
        pipeline.run()

        connection = clean.connect()
        with connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM datatrust.raw_events")
            assert cursor.fetchone()[0] == 4
            cursor.execute("SELECT count(*) FROM datatrust.quarantine")
            assert cursor.fetchone()[0] == 1


class TestFailureRollsBackEverything:
    def test_a_failed_batch_leaves_no_trace(self, broker, clean, settings) -> None:
        for envelope in _orders(10):
            broker.producer().send(TOPIC, envelope.model_dump_json().encode(), key=b"k")

        group = f"g-{uuid.uuid4().hex[:8]}"
        pipeline, consumer = _pipeline(broker, clean, settings, group)

        original = clean.insert_quarantine

        def explode(*args: object, **kwargs: object) -> int:
            msg = "storage failure"
            raise RuntimeError(msg)

        clean.insert_quarantine = explode
        try:
            with pytest.raises(RuntimeError, match="storage failure"):
                pipeline.run_once()
        finally:
            clean.insert_quarantine = original

        connection = clean.connect()
        with connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM datatrust.raw_events")
            assert cursor.fetchone()[0] == 0
            cursor.execute("SELECT count(*) FROM datatrust.processing_batches")
            assert cursor.fetchone()[0] == 0
        assert sum(consumer.committed(consumer.assignment()).values()) == 0
