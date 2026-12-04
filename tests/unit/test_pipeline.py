"""Ingestion pipeline semantics.

The important tests here are the ones about *ordering*: what is durable, what
is committed, and what happens when the process dies between the two.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from datatrust.config import Profile, Settings
from datatrust.ingestion import MemoryBroker
from datatrust.ingestion.pipeline import IngestionPipeline, categorise
from datatrust.simulation import EventGenerator, GeneratorConfig
from datatrust.storage import MemoryRepository
from datatrust.storage.models import BatchStatus, FailureCategory

pytestmark = pytest.mark.unit

TOPIC = "datatrust.orders"


@pytest.fixture
def settings() -> Settings:
    return Settings(
        profile=Profile.LIGHTWEIGHT,
        pg_password="test-only",
        kafka_batch_size=50,
        kafka_poll_timeout_seconds=0.01,
    )


@pytest.fixture
def broker() -> MemoryBroker:
    broker = MemoryBroker()
    broker.create_topics([TOPIC], partitions=2)
    return broker


@pytest.fixture
def repo() -> MemoryRepository:
    return MemoryRepository()


def _events(count: int, seed: int = 11) -> list[Any]:
    gen = EventGenerator(GeneratorConfig(seed=seed))
    orders = [e for e in gen.generate(count * 12) if e.event_type.value == "orders"]
    assert len(orders) >= count, "generator did not produce enough orders"
    return orders[:count]


def _produce(broker: MemoryBroker, envelopes: list[Any]) -> None:
    producer = broker.producer()
    for envelope in envelopes:
        producer.send(TOPIC, envelope.model_dump_json().encode(), key=envelope.entity_id.encode())


def _pipeline(
    broker: MemoryBroker, repo: MemoryRepository, settings: Settings, group: str = "g1"
) -> tuple[IngestionPipeline, Any]:
    consumer = broker.consumer(group)
    consumer.subscribe([TOPIC])
    pipeline = IngestionPipeline(
        consumer=consumer,
        repository=repo,
        topic=TOPIC,
        consumer_group=group,
        settings=settings,
    )
    return pipeline, consumer


class TestHappyPath:
    def test_all_valid_events_are_accepted(self, broker, repo, settings) -> None:
        _produce(broker, _events(40))
        pipeline, _ = _pipeline(broker, repo, settings)

        outcomes = pipeline.run()
        assert sum(o.accepted_count for o in outcomes) == 40
        assert sum(o.quarantined_count for o in outcomes) == 0
        assert len(repo.raw_events) == 40

    def test_batch_bookkeeping_is_recorded(self, broker, repo, settings) -> None:
        _produce(broker, _events(10))
        pipeline, _ = _pipeline(broker, repo, settings)
        outcome = pipeline.run_once()

        stored = repo.batch(None, outcome.batch_id)
        assert stored is not None
        assert stored["status"] == "COMMITTED"
        assert stored["record_count"] == 10
        assert stored["accepted_count"] == 10

    def test_offsets_are_committed_after_the_batch(self, broker, repo, settings) -> None:
        _produce(broker, _events(10))
        pipeline, consumer = _pipeline(broker, repo, settings)
        pipeline.run_once()

        committed = consumer.committed(consumer.assignment())
        assert sum(committed.values()) == 10

    def test_empty_poll_is_a_no_op(self, broker, repo, settings) -> None:
        pipeline, _ = _pipeline(broker, repo, settings)
        outcome = pipeline.run_once()
        assert outcome.record_count == 0
        assert repo.raw_events == {}


class TestQuarantine:
    def _send_raw(self, broker: MemoryBroker, payload: bytes) -> None:
        broker.producer().send(TOPIC, payload, key=b"k")

    def test_malformed_json_is_quarantined_with_evidence(self, broker, repo, settings) -> None:
        self._send_raw(broker, b"{not json at all")
        pipeline, _ = _pipeline(broker, repo, settings)
        outcome = pipeline.run_once()

        assert outcome.quarantined_count == 1
        assert not repo.raw_events
        evidence = repo.quarantine[0].evidence
        assert evidence and evidence[0]["error_type"] == "json_decode_error"

    def test_original_bytes_are_preserved_as_evidence(self, broker, repo, settings) -> None:
        self._send_raw(broker, b"{broken")
        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run_once()
        assert repo.quarantine[0].raw_payload == "{broken"

    def test_undecodable_bytes_do_not_crash_the_batch(self, broker, repo, settings) -> None:
        """A malformed event must not stall its partition."""
        self._send_raw(broker, b"\xff\xfe\x00bad")
        _produce(broker, _events(3))
        pipeline, _ = _pipeline(broker, repo, settings)
        outcome = pipeline.run_once()

        assert outcome.quarantined_count == 1
        assert outcome.accepted_count == 3

    def test_json_array_is_quarantined(self, broker, repo, settings) -> None:
        self._send_raw(broker, b'["not", "an", "object"]')
        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run_once()
        assert repo.quarantine[0].evidence[0]["error_type"] == "json_shape_error"

    def test_unknown_schema_version_is_schema_drift(self, broker, repo, settings) -> None:
        envelope = _events(1)[0]
        document = json.loads(envelope.model_dump_json())
        document["schema_version"] = 42
        self._send_raw(broker, json.dumps(document).encode())

        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run_once()

        record = repo.quarantine[0]
        assert record.failure_category is FailureCategory.SCHEMA_DRIFT
        # Routing metadata survives even though the payload is unreadable.
        assert record.entity_id == envelope.entity_id
        assert record.kafka_offset == 0

    def test_missing_required_field_is_categorised(self, broker, repo, settings) -> None:
        envelope = _events(1)[0]
        document = json.loads(envelope.model_dump_json())
        del document["payload"]["customer_id"]
        self._send_raw(broker, json.dumps(document).encode())

        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run_once()

        record = repo.quarantine[0]
        assert record.failure_category is FailureCategory.MISSING_REQUIRED_FIELD
        assert any(e["field_path"] == "customer_id" for e in record.evidence)

    def test_quarantined_events_never_reach_raw_storage(self, broker, repo, settings) -> None:
        """Invariant: invalid records cannot enter trusted storage."""
        self._send_raw(broker, b"{bad")
        _produce(broker, _events(5))
        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run()
        assert len(repo.raw_events) == 5


class TestIdempotency:
    def test_redelivered_events_are_counted_not_restored(self, broker, repo, settings) -> None:
        envelopes = _events(20)
        _produce(broker, envelopes)
        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run()
        assert len(repo.raw_events) == 20

        # The same events arrive again, as at-least-once delivery permits.
        _produce(broker, envelopes)
        outcomes = pipeline.run()

        assert sum(o.duplicate_count for o in outcomes) == 20
        assert sum(o.accepted_count for o in outcomes) == 0
        assert len(repo.raw_events) == 20

    def test_duplicates_are_not_counted_as_quarantine(self, broker, repo, settings) -> None:
        """A healthy replay must not look like a data quality incident."""
        envelopes = _events(10)
        _produce(broker, envelopes)
        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run()
        _produce(broker, envelopes)
        outcomes = pipeline.run()
        assert sum(o.quarantined_count for o in outcomes) == 0

    def test_stored_evidence_is_never_overwritten(self, broker, repo, settings) -> None:
        envelopes = _events(5)
        _produce(broker, envelopes)
        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run()
        first = dict(repo.raw_events)

        _produce(broker, envelopes)
        pipeline.run()
        assert repo.raw_events == first


class TestCrashBetweenPersistAndCommit:
    """The window the whole design is organised around."""

    def test_replay_after_a_lost_offset_commit_is_a_no_op(self, broker, repo, settings) -> None:
        _produce(broker, _events(30))
        pipeline, consumer = _pipeline(broker, repo, settings)

        # Persist the batch, then lose the offset commit, as a crash in the
        # window would: the data is durable but the broker does not know.
        outcome = pipeline.run_once()
        consumer.commit(dict.fromkeys(consumer.assignment(), 0))
        consumer.seek_to_committed()

        stored_before = dict(repo.raw_events)
        replayed = pipeline.run()

        assert sum(o.duplicate_count for o in replayed) == outcome.accepted_count
        assert sum(o.accepted_count for o in replayed) == 0
        assert repo.raw_events == stored_before

    def test_durable_checkpoint_lets_reconcile_skip_the_replay(
        self, broker, repo, settings
    ) -> None:
        """Our checkpoint is ahead of the broker, so no replay is needed."""
        _produce(broker, _events(30))
        pipeline, consumer = _pipeline(broker, repo, settings)
        pipeline.run_once()

        consumer.commit(dict.fromkeys(consumer.assignment(), 0))
        consumer.seek_to_committed()

        advanced = pipeline.reconcile_offsets()
        assert advanced, "reconcile should have advanced at least one partition"

        consumer.seek_to_committed()
        assert pipeline.run_once().record_count == 0

    def test_reconcile_does_nothing_without_a_checkpoint(self, broker, repo, settings) -> None:
        _produce(broker, _events(5))
        pipeline, _ = _pipeline(broker, repo, settings)
        assert pipeline.reconcile_offsets() == {}


class TestFailureHandling:
    def test_a_failed_persist_commits_no_offsets(self, broker, repo, settings) -> None:
        """Offsets must never move past data that was not written."""
        _produce(broker, _events(10))
        pipeline, consumer = _pipeline(broker, repo, settings)

        def explode(*args: object, **kwargs: object) -> int:
            msg = "disk is on fire"
            raise RuntimeError(msg)

        repo.insert_raw_events = explode  # type: ignore[method-assign]

        with pytest.raises(RuntimeError, match="disk is on fire"):
            pipeline.run_once()

        assert sum(consumer.committed(consumer.assignment()).values()) == 0
        assert repo.raw_events == {}

    def test_a_failed_batch_is_rolled_back_entirely(self, broker, repo, settings) -> None:
        _produce(broker, _events(10))
        pipeline, _ = _pipeline(broker, repo, settings)

        def explode(*args: object, **kwargs: object) -> int:
            msg = "constraint violated"
            raise RuntimeError(msg)

        repo.insert_quarantine = explode  # type: ignore[method-assign]
        with pytest.raises(RuntimeError):
            pipeline.run_once()

        assert repo.rollback_count == 1
        assert repo.batches == {}
        assert repo.checkpoints == {}

    def test_the_batch_must_account_for_every_record(self, broker, repo, settings) -> None:
        """Guards against a counting bug silently losing events."""
        _produce(broker, _events(10))
        pipeline, _ = _pipeline(broker, repo, settings)

        real = repo.insert_raw_events
        repo.insert_raw_events = lambda c, e: real(c, e) - 1  # type: ignore[method-assign]

        with pytest.raises(RuntimeError, match="does not account for its records"):
            pipeline.run_once()


class TestCategorisation:
    def test_schema_problems_outrank_field_problems(self) -> None:
        """Telling an operator a field is missing when the version is
        unreadable sends them down the wrong path."""
        from datatrust.contracts.registry import ValidationFailure

        failures = [
            ValidationFailure("customer_id", "missing", "missing"),
            ValidationFailure("schema_version", "unknown", "schema_incompatibility"),
        ]
        assert categorise(failures) is FailureCategory.SCHEMA_DRIFT

    def test_unknown_error_types_fall_back(self) -> None:
        from datatrust.contracts.registry import ValidationFailure

        failures = [ValidationFailure("x", "weird", "something_new")]
        assert categorise(failures) is FailureCategory.MISSING_REQUIRED_FIELD

    def test_no_failures_still_returns_a_category(self) -> None:
        assert categorise([]) is FailureCategory.MISSING_REQUIRED_FIELD


class TestBatchOutcome:
    def test_status_defaults_to_open(self, broker, repo, settings) -> None:
        _produce(broker, _events(5))
        pipeline, _ = _pipeline(broker, repo, settings)
        outcome = pipeline.run_once()
        assert outcome.status is BatchStatus.COMMITTED

    def test_offset_range_spans_the_batch(self, broker, repo, settings) -> None:
        _produce(broker, _events(10))
        pipeline, _ = _pipeline(broker, repo, settings)
        outcome = pipeline.run_once()
        total = sum(b["last"] - b["first"] + 1 for b in outcome.offset_range.values())
        assert total == 10


class TestTombstonesAndEmptyRecords:
    """A null-valued record is legitimate on a compacted topic.

    confluent-kafka returns ``None`` from ``message.value()`` for one. Before
    this was handled, such a record would have crashed the consumer rather
    than being accounted for.
    """

    def test_empty_payload_is_quarantined_not_crashed(self, broker, repo, settings) -> None:
        broker.producer().send(TOPIC, b"", key=b"deleted-key")
        pipeline, _ = _pipeline(broker, repo, settings)
        outcome = pipeline.run_once()

        assert outcome.quarantined_count == 1
        assert outcome.accepted_count == 0
        assert repo.quarantine[0].evidence[0]["error_type"] == "empty_payload"

    def test_empty_payload_is_distinct_from_malformed_json(self, broker, repo, settings) -> None:
        """Different causes need different evidence, or triage goes wrong."""
        broker.producer().send(TOPIC, b"", key=b"a")
        broker.producer().send(TOPIC, b"{oops", key=b"b")
        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run_once()

        error_types = {record.evidence[0]["error_type"] for record in repo.quarantine}
        assert error_types == {"empty_payload", "json_decode_error"}

    def test_a_tombstone_does_not_stall_the_partition(self, broker, repo, settings) -> None:
        broker.producer().send(TOPIC, b"", key=b"tombstone")
        _produce(broker, _events(6))
        pipeline, _ = _pipeline(broker, repo, settings)
        outcome = pipeline.run_once()

        assert outcome.accepted_count == 6
        assert outcome.quarantined_count == 1
        assert outcome.accounted_for

    def test_coordinates_survive_for_replay(self, broker, repo, settings) -> None:
        """Quarantined tombstones must still be locatable in the log."""
        broker.producer().send(TOPIC, b"", key=b"t")
        pipeline, _ = _pipeline(broker, repo, settings)
        pipeline.run_once()

        record = repo.quarantine[0]
        assert record.kafka_topic == TOPIC
        assert record.kafka_offset == 0
        assert record.kafka_partition is not None
