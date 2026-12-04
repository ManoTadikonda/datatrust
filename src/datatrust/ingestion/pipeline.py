"""The poll-process-persist-commit loop.

Ordering is the whole point:

1. Poll a bounded batch.
2. Decode and validate every record. Bad ones become quarantine rows; they do
   not abort the batch, because one malformed event must not stall a partition.
3. Write accepted events, quarantine rows, batch bookkeeping, and the durable
   offset checkpoint inside **one** transaction.
4. Only then commit offsets to the broker.

A crash between 3 and 4 replays the batch, which is safe because every write
is idempotent. A crash before 3 loses nothing. There is no ordering that gives
exactly-once delivery without a distributed transaction, so we take
at-least-once delivery and make reapplication a no-op instead.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from pydantic import ValidationError

from datatrust.config import Settings, get_settings
from datatrust.contracts.base import EventEnvelope
from datatrust.contracts.registry import (
    ContractRegistry,
    ValidationFailure,
    default_registry,
    failures_from_validation_error,
)
from datatrust.errors import ContractViolationError, SchemaIncompatibilityError
from datatrust.ingestion.broker import Consumer, ConsumerRecord
from datatrust.logging import get_logger
from datatrust.storage.models import (
    BatchOutcome,
    BatchStatus,
    FailureCategory,
    QuarantineRecord,
    RawEvent,
)
from datatrust.storage.protocol import Repository

logger = get_logger(__name__)

#: Maps a pydantic error type onto the failure category an operator would use
#: to triage it. Anything unrecognised falls back to MISSING_REQUIRED_FIELD,
#: which is the most common contract failure in practice.
_ERROR_CATEGORY: dict[str, FailureCategory] = {
    "missing": FailureCategory.MISSING_REQUIRED_FIELD,
    "none_required": FailureCategory.NULL_VIOLATION,
    "string_type": FailureCategory.NULL_VIOLATION,
    "greater_than": FailureCategory.RANGE_VIOLATION,
    "greater_than_equal": FailureCategory.RANGE_VIOLATION,
    "less_than": FailureCategory.RANGE_VIOLATION,
    "less_than_equal": FailureCategory.RANGE_VIOLATION,
    "too_short": FailureCategory.RANGE_VIOLATION,
    "too_long": FailureCategory.RANGE_VIOLATION,
    "decimal_max_places": FailureCategory.RANGE_VIOLATION,
    "schema_incompatibility": FailureCategory.SCHEMA_DRIFT,
    "literal_error": FailureCategory.SCHEMA_DRIFT,
    "extra_forbidden": FailureCategory.SCHEMA_DRIFT,
}


@dataclass(frozen=True, slots=True)
class Classified:
    """A batch split into what can be stored and what cannot."""

    accepted: list[RawEvent]
    quarantined: list[QuarantineRecord]


class IngestionPipeline:
    """Consumes a topic and lands events durably."""

    def __init__(
        self,
        *,
        consumer: Consumer,
        repository: Repository,
        topic: str,
        consumer_group: str | None = None,
        registry: ContractRegistry | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._consumer = consumer
        self._repository = repository
        self._registry = registry or default_registry
        self._topic = topic
        self._consumer_group = consumer_group or self._settings.kafka_consumer_group

    # -- startup reconciliation ---------------------------------------------

    def reconcile_offsets(self) -> dict[int, int]:
        """Close the gap left by a crash between persist and offset commit.

        If our durable checkpoint is ahead of the broker's committed offset,
        the batch *was* persisted and only the commit was lost. Re-committing
        from the checkpoint skips a replay that would otherwise be pure work
        for no effect. Returns the partitions that were advanced.
        """
        assignment = [tp for tp in self._consumer.assignment() if tp.topic == self._topic]
        if not assignment:
            return {}

        with self._repository.transaction() as connection:
            durable = self._repository.durable_offsets(
                connection, consumer_group=self._consumer_group, topic=self._topic
            )
        if not durable:
            return {}

        committed = self._consumer.committed(assignment)
        advanced: dict[int, int] = {}
        to_commit = {}
        for topic_partition in assignment:
            ours = durable.get(topic_partition.partition)
            theirs = committed.get(topic_partition, 0)
            if ours is not None and ours > theirs:
                to_commit[topic_partition] = ours
                advanced[topic_partition.partition] = ours

        if to_commit:
            self._consumer.commit(to_commit)
            logger.info(
                "offsets_reconciled",
                topic=self._topic,
                partitions=advanced,
                reason="durable checkpoint ahead of broker commit",
            )
        return advanced

    # -- the loop -----------------------------------------------------------

    def run_once(self) -> BatchOutcome:
        """Process at most one batch. Returns what happened."""
        started = time.perf_counter()
        batch_id = uuid4()
        outcome = BatchOutcome(
            batch_id=batch_id,
            consumer_group=self._consumer_group,
            topic=self._topic,
        )

        records = self._consumer.poll(
            self._settings.kafka_batch_size,
            self._settings.kafka_poll_timeout_seconds,
        )
        if not records:
            outcome.status = BatchStatus.COMMITTED
            outcome.duration_ms = int((time.perf_counter() - started) * 1000)
            return outcome

        outcome.record_count = len(records)
        outcome.record_offsets(records)

        classified = self.classify(records, batch_id=batch_id)

        try:
            with self._repository.transaction() as connection:
                self._repository.open_batch(connection, outcome)

                inserted = self._repository.insert_raw_events(connection, classified.accepted)
                outcome.accepted_count = inserted
                # Anything the unique constraint rejected was already stored by
                # an earlier delivery. That is at-least-once working, not a
                # data quality problem, so it is counted separately.
                outcome.duplicate_count = len(classified.accepted) - inserted

                self._repository.insert_quarantine(connection, classified.quarantined)
                outcome.quarantined_count = len(classified.quarantined)

                self._repository.checkpoint_offsets(
                    connection,
                    consumer_group=self._consumer_group,
                    topic=self._topic,
                    offsets={
                        int(partition): bounds["last"] + 1
                        for partition, bounds in outcome.offset_range.items()
                    },
                )

                outcome.status = BatchStatus.COMMITTED
                outcome.duration_ms = int((time.perf_counter() - started) * 1000)

                # Two checks, and only the second one can actually fail.
                #
                # `accounted_for` compares counts that are derived from each
                # other, so it holds by construction; it is kept because the
                # database enforces the same CHECK and a mismatch would mean a
                # classification bug upstream.
                #
                # This one is the real guard: read back how many rows carry
                # this batch id and compare with what we are about to record.
                # A write path that under- or over-reports is caught here
                # rather than silently skewing every downstream count.
                written = self._repository.count_events_in_batch(connection, batch_id)
                if written != outcome.accepted_count:
                    msg = (
                        f"batch {batch_id} does not account for its records: "
                        f"storage holds {written} rows for this batch but the "
                        f"batch claims {outcome.accepted_count} accepted"
                    )
                    raise RuntimeError(msg)
                if not outcome.accounted_for:
                    msg = (
                        f"batch {batch_id} classification is inconsistent: "
                        f"{outcome.accepted_count} + {outcome.quarantined_count} + "
                        f"{outcome.duplicate_count} != {outcome.record_count}"
                    )
                    raise RuntimeError(msg)
                self._repository.close_batch(connection, outcome)
        except Exception as exc:
            # The transaction rolled back, so nothing was persisted and the
            # offsets were never committed. The batch will be redelivered.
            outcome.status = BatchStatus.FAILED
            outcome.error_type = type(exc).__name__
            outcome.error_message = str(exc)[:500]
            outcome.duration_ms = int((time.perf_counter() - started) * 1000)
            logger.error(
                "batch_failed",
                batch_id=str(batch_id),
                topic=self._topic,
                records=outcome.record_count,
                error_type=outcome.error_type,
                exc_info=True,
            )
            raise

        # Durable. Only now may the broker's offsets move.
        self._consumer.commit(outcome.next_offsets(self._topic))

        logger.info(
            "batch_committed",
            batch_id=str(batch_id),
            topic=self._topic,
            records=outcome.record_count,
            accepted=outcome.accepted_count,
            quarantined=outcome.quarantined_count,
            duplicates=outcome.duplicate_count,
            duration_ms=outcome.duration_ms,
        )
        return outcome

    def run(self, *, max_batches: int | None = None) -> list[BatchOutcome]:
        """Process batches until ``max_batches`` or until the topic is drained."""
        outcomes: list[BatchOutcome] = []
        batches = 0
        while max_batches is None or batches < max_batches:
            outcome = self.run_once()
            batches += 1
            if outcome.record_count == 0:
                break
            outcomes.append(outcome)
        return outcomes

    # -- classification -----------------------------------------------------

    def classify(self, records: list[ConsumerRecord], *, batch_id: UUID) -> Classified:
        """Split records into storable events and quarantine rows."""
        accepted: list[RawEvent] = []
        quarantined: list[QuarantineRecord] = []

        for record in records:
            envelope, failures = self._decode(record)
            if envelope is None:
                quarantined.append(self._quarantine(record, failures, batch_id=batch_id))
                continue

            try:
                self._registry.validate(envelope)
            except SchemaIncompatibilityError as exc:
                quarantined.append(
                    self._quarantine(
                        record,
                        [
                            ValidationFailure(
                                field_path="schema_version",
                                message=str(exc),
                                error_type="schema_incompatibility",
                                observed=envelope.schema_version,
                            )
                        ],
                        batch_id=batch_id,
                        envelope=envelope,
                    )
                )
                continue
            except ContractViolationError as exc:
                detail: list[ValidationFailure] = getattr(exc, "failures", [])
                quarantined.append(
                    self._quarantine(
                        record,
                        detail
                        or [
                            ValidationFailure(
                                field_path=exc.field or "<root>",
                                message=str(exc),
                                error_type="contract_violation",
                            )
                        ],
                        batch_id=batch_id,
                        envelope=envelope,
                    )
                )
                continue

            accepted.append(RawEvent.from_envelope(envelope, record=record, batch_id=batch_id))

        return Classified(accepted=accepted, quarantined=quarantined)

    def _decode(
        self, record: ConsumerRecord
    ) -> tuple[EventEnvelope | None, list[ValidationFailure]]:
        """Turn bytes into an envelope, or explain why that is impossible."""
        if not record.value:
            # Empty or tombstoned record. Reported distinctly because "not
            # valid JSON" would send an operator looking for a malformed
            # producer when the real answer is a null-valued key.
            return None, [
                ValidationFailure(
                    field_path="<root>",
                    message="record has no payload (empty value or tombstone)",
                    error_type="empty_payload",
                )
            ]

        try:
            text = record.value.decode("utf-8")
        except UnicodeDecodeError as exc:
            return None, [
                ValidationFailure(
                    field_path="<bytes>",
                    message=f"payload is not valid UTF-8: {exc}",
                    error_type="decode_error",
                )
            ]

        try:
            document: Any = json.loads(text)
        except json.JSONDecodeError as exc:
            return None, [
                ValidationFailure(
                    field_path="<root>",
                    message=f"payload is not valid JSON: {exc.msg} at position {exc.pos}",
                    error_type="json_decode_error",
                )
            ]

        if not isinstance(document, dict):
            return None, [
                ValidationFailure(
                    field_path="<root>",
                    message=f"expected a JSON object, got {type(document).__name__}",
                    error_type="json_shape_error",
                )
            ]

        try:
            return EventEnvelope.model_validate(document), []
        except ValidationError as exc:
            return None, failures_from_validation_error(exc)

    def _quarantine(
        self,
        record: ConsumerRecord,
        failures: list[ValidationFailure],
        *,
        batch_id: UUID,
        envelope: EventEnvelope | None = None,
    ) -> QuarantineRecord:
        return QuarantineRecord(
            raw_payload=_safe_text(record.value),
            failure_category=categorise(failures),
            evidence=[
                {
                    "field_path": failure.field_path,
                    "message": failure.message,
                    "error_type": failure.error_type,
                    "observed": failure.observed,
                }
                for failure in failures
            ],
            idempotency_key=envelope.idempotency_key if envelope else None,
            event_id=envelope.event_id if envelope else None,
            event_type=envelope.event_type if envelope else None,
            schema_version=envelope.schema_version if envelope else None,
            entity_id=envelope.entity_id if envelope else None,
            parsed_payload=envelope.payload if envelope else None,
            kafka_topic=record.topic,
            kafka_partition=record.partition,
            kafka_offset=record.offset,
            batch_id=batch_id,
        )


def categorise(failures: list[ValidationFailure]) -> FailureCategory:
    """Pick the category that best describes a set of failures.

    Schema problems win over field problems: if the consumer cannot read the
    version at all, telling an operator that a field is missing is misleading.
    """
    if not failures:
        return FailureCategory.MISSING_REQUIRED_FIELD

    categories = [
        _ERROR_CATEGORY.get(failure.error_type, FailureCategory.MISSING_REQUIRED_FIELD)
        for failure in failures
    ]
    if FailureCategory.SCHEMA_DRIFT in categories:
        return FailureCategory.SCHEMA_DRIFT
    return categories[0]


def _safe_text(value: bytes) -> str:
    """Quarantine evidence must survive undecodable bytes."""
    return value.decode("utf-8", errors="replace")
