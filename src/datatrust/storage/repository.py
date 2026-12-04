"""PostgreSQL persistence for the ingestion path.

The ordering rule the whole correctness argument rests on lives here:
everything a batch produced is written inside **one** transaction, and the
Kafka offsets are only committed after that transaction returns. A crash
anywhere before the commit replays the batch; a crash after it is harmless
because every write is idempotent.

``psycopg`` is imported lazily so the domain layer and the unit suite do not
require a database driver to be installed.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any
from uuid import UUID

from datatrust.config import Settings, get_settings
from datatrust.logging import get_logger
from datatrust.storage.models import BatchOutcome, QuarantineRecord, RawEvent

if TYPE_CHECKING:
    import psycopg

logger = get_logger(__name__)


class PostgresRepository:
    """Writes raw events, quarantine rows, and batch bookkeeping."""

    def __init__(self, settings: Settings | None = None, *, dsn: str | None = None) -> None:
        self._settings = settings or get_settings()
        self._dsn = dsn or self._settings.pg_dsn
        self._connection: psycopg.Connection | None = None

    # -- connection management ---------------------------------------------

    def connect(self) -> psycopg.Connection:
        import psycopg

        if self._connection is None or self._connection.closed:
            self._connection = psycopg.connect(self._dsn, autocommit=False)
        return self._connection

    def close(self) -> None:
        if self._connection is not None and not self._connection.closed:
            self._connection.close()
        self._connection = None

    def __enter__(self) -> PostgresRepository:
        self.connect()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    @contextmanager
    def transaction(self) -> Iterator[psycopg.Connection]:
        """One atomic unit of work.

        A batch's raw events, quarantine rows, and bookkeeping all go inside a
        single one of these. Partial persistence would let an offset commit
        advance past data that was never fully written.
        """
        connection = self.connect()
        with connection.transaction():
            yield connection

    # -- raw events ---------------------------------------------------------

    def insert_raw_events(self, connection: psycopg.Connection, events: Sequence[RawEvent]) -> int:
        """Insert accepted events, skipping ones already present.

        Returns how many were actually inserted. The difference between that
        and ``len(events)`` is the duplicate count, and it comes from the
        database rather than from an application-side set, so it stays correct
        across process restarts and concurrent consumers.
        """
        if not events:
            return 0

        rows = [
            (
                event.idempotency_key,
                event.event_id,
                event.event_type.value,
                event.schema_version,
                event.entity_id,
                event.event_timestamp,
                event.ingestion_timestamp,
                event.producer,
                json.dumps(event.payload, default=str),
                event.kafka_topic,
                event.kafka_partition,
                event.kafka_offset,
                event.batch_id,
            )
            for event in events
        ]

        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO datatrust.raw_events
                    (idempotency_key, event_id, event_type, schema_version,
                     entity_id, event_timestamp, ingestion_timestamp, producer,
                     payload, kafka_topic, kafka_partition, kafka_offset, batch_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                rows,
                returning=False,
            )
            # executemany cannot report per-row conflicts, so count what landed.
            keys = [event.idempotency_key for event in events]
            cursor.execute(
                """
                SELECT count(*) FROM datatrust.raw_events
                WHERE idempotency_key = ANY(%s) AND batch_id = %s
                """,
                (keys, events[0].batch_id),
            )
            row = cursor.fetchone()
            return int(row[0]) if row else 0

    def count_events_in_batch(self, connection: psycopg.Connection, batch_id: UUID) -> int:
        """How many raw rows this batch actually wrote.

        Read back from storage rather than trusted from the insert's return
        value, so a miscount in the write path is caught instead of being
        propagated into the batch bookkeeping.
        """
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT count(*) FROM datatrust.raw_events WHERE batch_id = %s",
                (batch_id,),
            )
            row = cursor.fetchone()
            return int(row[0]) if row else 0

    def raw_event_count(self, connection: psycopg.Connection) -> int:
        with connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM datatrust.raw_events")
            row = cursor.fetchone()
            return int(row[0]) if row else 0

    # -- quarantine ---------------------------------------------------------

    def insert_quarantine(
        self, connection: psycopg.Connection, records: Sequence[QuarantineRecord]
    ) -> int:
        if not records:
            return 0

        rows = [
            (
                record.idempotency_key,
                record.event_id,
                record.event_type.value if record.event_type else None,
                record.schema_version,
                record.entity_id,
                record.raw_payload,
                json.dumps(record.parsed_payload, default=str)
                if record.parsed_payload is not None
                else None,
                record.failure_category.value,
                record.evidence_json,
                record.quality_check_id,
                record.kafka_topic,
                record.kafka_partition,
                record.kafka_offset,
                record.batch_id,
            )
            for record in records
        ]

        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO datatrust.quarantine
                    (idempotency_key, event_id, event_type, schema_version,
                     entity_id, raw_payload, parsed_payload, failure_category,
                     evidence, quality_check_id, kafka_topic, kafka_partition,
                     kafka_offset, batch_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                rows,
            )
        return len(records)

    # -- batch bookkeeping --------------------------------------------------

    def open_batch(self, connection: psycopg.Connection, outcome: BatchOutcome) -> None:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO datatrust.processing_batches
                    (batch_id, consumer_group, topic, status, attempt)
                VALUES (%s, %s, %s, 'OPEN', %s)
                """,
                (outcome.batch_id, outcome.consumer_group, outcome.topic, outcome.attempt),
            )

    def close_batch(self, connection: psycopg.Connection, outcome: BatchOutcome) -> None:
        """Finalise a batch row.

        ``committed_at`` is set only for COMMITTED, matching the CHECK
        constraint that ties the two together.
        """
        committed = outcome.status.value == "COMMITTED"
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE datatrust.processing_batches
                   SET status = %s,
                       record_count = %s,
                       accepted_count = %s,
                       quarantined_count = %s,
                       duplicate_count = %s,
                       offset_range = %s::jsonb,
                       error_type = %s,
                       error_message = %s,
                       duration_ms = %s,
                       committed_at = CASE WHEN %s THEN now() ELSE NULL END
                 WHERE batch_id = %s
                """,
                (
                    outcome.status.value,
                    outcome.record_count,
                    outcome.accepted_count,
                    outcome.quarantined_count,
                    outcome.duplicate_count,
                    outcome.offset_range_json,
                    outcome.error_type,
                    outcome.error_message,
                    outcome.duration_ms,
                    committed,
                    outcome.batch_id,
                ),
            )

    def batch(self, connection: psycopg.Connection, batch_id: UUID) -> dict[str, Any] | None:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT batch_id, status, record_count, accepted_count,
                       quarantined_count, duplicate_count, attempt
                  FROM datatrust.processing_batches
                 WHERE batch_id = %s
                """,
                (batch_id,),
            )
            row = cursor.fetchone()
            if row is None:
                return None
            return {
                "batch_id": row[0],
                "status": row[1],
                "record_count": row[2],
                "accepted_count": row[3],
                "quarantined_count": row[4],
                "duplicate_count": row[5],
                "attempt": row[6],
            }

    # -- offset checkpoints -------------------------------------------------

    def checkpoint_offsets(
        self,
        connection: psycopg.Connection,
        *,
        consumer_group: str,
        topic: str,
        offsets: dict[int, int],
    ) -> None:
        """Record the highest offset per partition whose effects are durable.

        Written inside the batch transaction. On restart this is compared with
        Kafka's committed offset: if ours is ahead, the batch was persisted but
        the offset commit did not land, and the replay can be skipped.
        """
        if not offsets:
            return
        rows = [
            (consumer_group, topic, partition, offset)
            for partition, offset in sorted(offsets.items())
        ]
        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO datatrust.offset_checkpoints
                    (consumer_group, topic, partition_id, durable_offset)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (consumer_group, topic, partition_id) DO UPDATE
                   SET durable_offset = GREATEST(
                           datatrust.offset_checkpoints.durable_offset,
                           EXCLUDED.durable_offset
                       ),
                       updated_at = now()
                """,
                rows,
            )

    def durable_offsets(
        self, connection: psycopg.Connection, *, consumer_group: str, topic: str
    ) -> dict[int, int]:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT partition_id, durable_offset
                  FROM datatrust.offset_checkpoints
                 WHERE consumer_group = %s AND topic = %s
                """,
                (consumer_group, topic),
            )
            return {int(row[0]): int(row[1]) for row in cursor.fetchall()}
