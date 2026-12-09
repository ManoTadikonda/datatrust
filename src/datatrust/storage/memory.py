"""An in-process store with the same contract as the Postgres repository.

Serves two purposes: it backs the ``lightweight`` profile on machines that
cannot run the full stack, and it lets the pipeline's semantics be tested
exhaustively without a database.

It enforces the invariants the SQL schema enforces, because a test that passes
here and fails against Postgres is worse than no test. Specifically: raw events
are unique on idempotency key, raw events are append-only, and a committed
batch must account for every record it read.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from typing import Any
from uuid import UUID

from datatrust.errors import DataTrustError
from datatrust.storage.models import BatchOutcome, QuarantineRecord, RawEvent


class InvariantViolationError(DataTrustError):
    """An in-memory write broke a rule the SQL schema would have rejected."""


class _Txn:
    """Stand-in for a psycopg connection. Carries no behaviour of its own."""

    def __init__(self, store: MemoryRepository) -> None:
        self.store = store


class MemoryRepository:
    """Append-only event store with batch and offset bookkeeping."""

    def __init__(self) -> None:
        self.raw_events: dict[str, RawEvent] = {}
        self.quarantine: list[QuarantineRecord] = []
        self.batches: dict[UUID, BatchOutcome] = {}
        self.checkpoints: dict[tuple[str, str, int], int] = {}
        self._in_transaction = False
        self._rolled_back = 0

    # -- connection management ---------------------------------------------

    def connect(self) -> _Txn:
        return _Txn(self)

    def close(self) -> None:
        return None

    def __enter__(self) -> MemoryRepository:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    @contextmanager
    def transaction(self) -> Iterator[_Txn]:
        """Atomic unit of work, with rollback on failure.

        Snapshots the whole store and restores it if the block raises, so a
        failed batch leaves exactly no trace, as a rolled-back transaction
        would.

        The snapshot is a shallow copy of every collection, which makes this
        O(rows) per transaction and therefore O(rows^2) over a long run.
        Measured: ingestion holds ~57,000 events/s at 100,000 events and falls
        to ~21,000/s at 1,000,000. That is a property of this test double, not
        of the system — the PostgreSQL repository uses real transactions and
        does not copy anything. Replacing this with an undo journal would make
        it linear; it has not been needed, because the lightweight profile
        exists for demos and tests rather than for volume.
        """
        snapshot = (
            dict(self.raw_events),
            list(self.quarantine),
            dict(self.batches),
            dict(self.checkpoints),
        )
        self._in_transaction = True
        try:
            yield _Txn(self)
        except Exception:
            self.raw_events, self.quarantine, self.batches, self.checkpoints = (
                snapshot[0],
                snapshot[1],
                snapshot[2],
                snapshot[3],
            )
            self._rolled_back += 1
            raise
        finally:
            self._in_transaction = False

    @property
    def rollback_count(self) -> int:
        return self._rolled_back

    # -- raw events ---------------------------------------------------------

    def insert_raw_events(self, connection: _Txn, events: Sequence[RawEvent]) -> int:
        """Insert, skipping keys already present. Returns rows actually added."""
        inserted = 0
        for event in events:
            if event.idempotency_key in self.raw_events:
                # Mirrors ON CONFLICT DO NOTHING: the existing row wins and is
                # never overwritten, because raw evidence is immutable.
                continue
            self.raw_events[event.idempotency_key] = event
            inserted += 1
        return inserted

    def count_events_in_batch(self, connection: _Txn, batch_id: UUID) -> int:
        """How many raw rows this batch actually wrote."""
        return sum(1 for event in self.raw_events.values() if event.batch_id == batch_id)

    def raw_event_count(self, connection: _Txn) -> int:
        return len(self.raw_events)

    # -- quarantine ---------------------------------------------------------

    def insert_quarantine(self, connection: _Txn, records: Sequence[QuarantineRecord]) -> int:
        self.quarantine.extend(records)
        return len(records)

    # -- batch bookkeeping --------------------------------------------------

    def open_batch(self, connection: _Txn, outcome: BatchOutcome) -> None:
        if outcome.batch_id in self.batches:
            msg = f"batch {outcome.batch_id} already exists"
            raise InvariantViolationError(msg)
        self.batches[outcome.batch_id] = replace(outcome)

    def close_batch(self, connection: _Txn, outcome: BatchOutcome) -> None:
        if outcome.status.value == "COMMITTED" and not outcome.accounted_for:
            msg = (
                "committed batch does not account for its records "
                f"({outcome.accepted_count}+{outcome.quarantined_count}"
                f"+{outcome.duplicate_count} != {outcome.record_count})"
            )
            raise InvariantViolationError(msg)
        self.batches[outcome.batch_id] = replace(outcome)

    def batch(self, connection: _Txn, batch_id: UUID) -> dict[str, Any] | None:
        outcome = self.batches.get(batch_id)
        if outcome is None:
            return None
        return {
            "batch_id": outcome.batch_id,
            "status": outcome.status.value,
            "record_count": outcome.record_count,
            "accepted_count": outcome.accepted_count,
            "quarantined_count": outcome.quarantined_count,
            "duplicate_count": outcome.duplicate_count,
            "attempt": outcome.attempt,
        }

    # -- offset checkpoints -------------------------------------------------

    def checkpoint_offsets(
        self,
        connection: _Txn,
        *,
        consumer_group: str,
        topic: str,
        offsets: dict[int, int],
    ) -> None:
        for partition, offset in offsets.items():
            key = (consumer_group, topic, partition)
            # GREATEST(), as in the SQL: a checkpoint never moves backwards.
            self.checkpoints[key] = max(self.checkpoints.get(key, 0), offset)

    def durable_offsets(
        self, connection: _Txn, *, consumer_group: str, topic: str
    ) -> dict[int, int]:
        return {
            partition: offset
            for (group, stored_topic, partition), offset in self.checkpoints.items()
            if group == consumer_group and stored_topic == topic
        }
