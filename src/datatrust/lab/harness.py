"""Wiring that lets a scenario drive the real system.

The lab runs the *actual* ingestion pipeline, quality engine, incident
manager, and recovery engine. The only substitutions are the broker and the
stores, and both are the in-process implementations that enforce the same
invariants as Kafka and PostgreSQL do. Nothing under test is mocked; if the
pipeline has a bug, the scenarios see it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from datatrust.config import Profile, Settings
from datatrust.contracts.base import EventEnvelope, EventType
from datatrust.incidents.manager import IncidentManager
from datatrust.ingestion import MemoryBroker
from datatrust.ingestion.memory import MemoryConsumer
from datatrust.ingestion.pipeline import IngestionPipeline
from datatrust.quality import QualityEngine
from datatrust.quality.config import QualityConfig, load_config
from datatrust.recovery import MemoryRecoverySource, RecoveryEngine
from datatrust.simulation import EventGenerator, GeneratorConfig
from datatrust.storage import MemoryRepository

DATASET = "analytics.fact_orders"
PARTITION = "2026-12-06"


@dataclass
class LabContext:
    """Everything a scenario needs, freshly wired per run."""

    settings: Settings
    broker: MemoryBroker
    repository: MemoryRepository
    source: MemoryRecoverySource
    quality: QualityEngine
    incidents: IncidentManager
    recovery: RecoveryEngine
    generator: EventGenerator
    topic: str
    consumer_group: str = "failure-lab"
    _consumer: MemoryConsumer | None = field(default=None, repr=False)

    # -- producing ----------------------------------------------------------

    def orders(self, count: int) -> list[EventEnvelope]:
        """Generate valid order events."""
        produced: list[EventEnvelope] = []
        while len(produced) < count:
            produced.extend(
                envelope
                for envelope in self.generator.generate(count * 12)
                if envelope.event_type is EventType.ORDER
            )
        return produced[:count]

    def publish(self, envelopes: list[EventEnvelope]) -> None:
        producer = self.broker.producer()
        for envelope in envelopes:
            producer.send(
                self.topic,
                envelope.model_dump_json().encode(),
                key=envelope.entity_id.encode(),
            )

    def publish_raw(self, payloads: list[bytes], *, key: bytes = b"lab") -> None:
        """Publish bytes directly, for payloads that are deliberately invalid."""
        producer = self.broker.producer()
        for payload in payloads:
            producer.send(self.topic, payload, key=key)

    # -- consuming ----------------------------------------------------------

    @property
    def consumer(self) -> MemoryConsumer:
        if self._consumer is None:
            consumer = self.broker.consumer(self.consumer_group)
            consumer.subscribe([self.topic])
            self._consumer = consumer
        return self._consumer

    def pipeline(self) -> IngestionPipeline:
        return IngestionPipeline(
            consumer=self.consumer,
            repository=self.repository,
            topic=self.topic,
            consumer_group=self.consumer_group,
            settings=self.settings,
        )

    def ingest(self) -> list[Any]:
        """Drain the topic through the real pipeline."""
        return self.pipeline().run()

    # -- inspecting ---------------------------------------------------------

    def stored_rows(self) -> list[dict[str, Any]]:
        """Accepted events, in the row shape the quality checks expect."""
        return [
            {
                "event_id": event.event_id,
                "event_type": event.event_type.value,
                "schema_version": event.schema_version,
                "entity_id": event.entity_id,
                "event_timestamp": event.event_timestamp,
                "ingestion_timestamp": event.ingestion_timestamp,
                "idempotency_key": event.idempotency_key,
                "payload": event.payload,
            }
            for event in self.repository.raw_events.values()
        ]

    @property
    def quarantined(self) -> list[Any]:
        return self.repository.quarantine

    def quarantine_categories(self) -> set[str]:
        return {record.failure_category.value for record in self.quarantined}


def build_context(
    *,
    seed: int = 20261206,
    partitions: int = 2,
    batch_size: int = 200,
    config: QualityConfig | None = None,
) -> LabContext:
    """Create an isolated lab, so scenarios cannot contaminate each other."""
    settings = Settings(
        profile=Profile.LIGHTWEIGHT,
        pg_password="lab-only",
        kafka_batch_size=batch_size,
        kafka_poll_timeout_seconds=0.01,
        sim_seed=seed,
        recovery_max_attempts=3,
    )
    broker = MemoryBroker()
    topic = settings.topic(EventType.ORDER.value)
    broker.create_topics([topic], partitions=partitions)

    quality_config = config or load_config()
    source = MemoryRecoverySource()

    return LabContext(
        settings=settings,
        broker=broker,
        repository=MemoryRepository(),
        source=source,
        quality=QualityEngine(quality_config),
        incidents=IncidentManager(quality_config),
        recovery=RecoveryEngine(source, settings=settings),
        generator=EventGenerator(GeneratorConfig(seed=seed)),
        topic=topic,
    )
