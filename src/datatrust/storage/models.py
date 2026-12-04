"""Rows the ingestion path writes.

Defined as plain dataclasses rather than pydantic models: these are already
validated by the time they get here, and the ingestion loop constructs
millions of them.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from datatrust.contracts.base import EventEnvelope, EventType
from datatrust.ingestion.broker import ConsumerRecord, TopicPartition


class FailureCategory(StrEnum):
    """Mirrors ``datatrust.failure_category`` in the SQL schema.

    Kept in sync by a test: a value here with no counterpart in the enum would
    fail at insert time, in production, on the unhappy path.
    """

    DUPLICATE_EVENT = "DUPLICATE_EVENT"
    SCHEMA_DRIFT = "SCHEMA_DRIFT"
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    LATE_ARRIVING_DATA = "LATE_ARRIVING_DATA"
    CONSUMER_INTERRUPTION = "CONSUMER_INTERRUPTION"
    PROCESSING_FAILURE = "PROCESSING_FAILURE"
    FINANCIAL_RECONCILIATION = "FINANCIAL_RECONCILIATION"
    DOWNSTREAM_CORRUPTION = "DOWNSTREAM_CORRUPTION"
    REFERENTIAL_INTEGRITY = "REFERENTIAL_INTEGRITY"
    FRESHNESS_VIOLATION = "FRESHNESS_VIOLATION"
    VOLUME_ANOMALY = "VOLUME_ANOMALY"
    RANGE_VIOLATION = "RANGE_VIOLATION"
    NULL_VIOLATION = "NULL_VIOLATION"


class BatchStatus(StrEnum):
    """Mirrors ``datatrust.batch_status``."""

    OPEN = "OPEN"
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    REPLAYED = "REPLAYED"


@dataclass(frozen=True, slots=True)
class RawEvent:
    """An accepted event, bound for the append-only evidence table."""

    idempotency_key: str
    event_id: str
    event_type: EventType
    schema_version: int
    entity_id: str
    event_timestamp: datetime
    ingestion_timestamp: datetime
    payload: dict[str, Any]
    producer: str = "event-generator"
    kafka_topic: str | None = None
    kafka_partition: int | None = None
    kafka_offset: int | None = None
    batch_id: UUID | None = None

    @classmethod
    def from_envelope(
        cls,
        envelope: EventEnvelope,
        *,
        record: ConsumerRecord | None = None,
        batch_id: UUID | None = None,
    ) -> RawEvent:
        """Build a row, carrying the Kafka coordinates when there are any.

        Those coordinates are what lets a recovery replay a specific range
        rather than rescanning a whole topic.
        """
        return cls(
            idempotency_key=envelope.idempotency_key,
            event_id=envelope.event_id,
            event_type=envelope.event_type,
            schema_version=envelope.schema_version,
            entity_id=envelope.entity_id,
            event_timestamp=envelope.event_timestamp,
            ingestion_timestamp=envelope.ingestion_timestamp,
            payload=envelope.payload,
            producer=envelope.producer,
            kafka_topic=record.topic if record else None,
            kafka_partition=record.partition if record else None,
            kafka_offset=record.offset if record else None,
            batch_id=batch_id,
        )


@dataclass(frozen=True, slots=True)
class QuarantineRecord:
    """An event that could not be accepted, with queryable evidence.

    ``raw_payload`` is text, not JSON: an event can be quarantined precisely
    because it is not valid JSON, and the original bytes are the evidence.
    """

    raw_payload: str
    failure_category: FailureCategory
    evidence: list[dict[str, Any]]
    idempotency_key: str | None = None
    event_id: str | None = None
    event_type: EventType | None = None
    schema_version: int | None = None
    entity_id: str | None = None
    parsed_payload: dict[str, Any] | None = None
    quality_check_id: str | None = None
    kafka_topic: str | None = None
    kafka_partition: int | None = None
    kafka_offset: int | None = None
    batch_id: UUID | None = None

    @property
    def evidence_json(self) -> str:
        return json.dumps(self.evidence, default=str)


@dataclass(slots=True)
class BatchOutcome:
    """What a single poll-process-persist cycle did.

    Counts are kept separate because they answer different questions:
    ``quarantined`` means the data was bad, ``duplicates`` means delivery was
    at-least-once and the idempotency constraint did its job. Conflating them
    would make a healthy replay look like a data quality incident.
    """

    batch_id: UUID
    consumer_group: str
    topic: str
    status: BatchStatus = BatchStatus.OPEN
    record_count: int = 0
    accepted_count: int = 0
    quarantined_count: int = 0
    duplicate_count: int = 0
    offset_range: dict[str, dict[str, int]] = field(default_factory=dict)
    attempt: int = 1
    error_type: str | None = None
    error_message: str | None = None
    duration_ms: int | None = None

    def record_offsets(self, records: list[ConsumerRecord]) -> None:
        """Note the first and last offset seen per partition."""
        for record in records:
            key = str(record.partition)
            bounds = self.offset_range.setdefault(
                key, {"first": record.offset, "last": record.offset}
            )
            bounds["first"] = min(bounds["first"], record.offset)
            bounds["last"] = max(bounds["last"], record.offset)

    def next_offsets(self, topic: str) -> dict[TopicPartition, int]:
        """Offsets to commit: one past the last record processed."""
        return {
            TopicPartition(topic, int(partition)): bounds["last"] + 1
            for partition, bounds in self.offset_range.items()
        }

    @property
    def accounted_for(self) -> bool:
        """Does the batch account for every record it claimed to read?

        Mirrors the database's CHECK constraint. Note that when the counts are
        filled in the usual way this holds by construction, because
        ``duplicate_count`` is derived as the complement of ``accepted_count``.
        It therefore catches a *classification* bug, not a persistence one;
        the pipeline cross-checks persistence against storage separately.
        """
        return (
            self.accepted_count + self.quarantined_count + self.duplicate_count == self.record_count
        )

    @property
    def offset_range_json(self) -> str:
        return json.dumps(self.offset_range)
