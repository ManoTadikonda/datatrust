"""The persistence contract the ingestion pipeline depends on.

Declaring this as a Protocol rather than letting the pipeline import
``PostgresRepository`` directly is what keeps the processing loop testable and
lets the ``lightweight`` profile swap in an in-memory store. It also enforces
the layering rule: the pipeline must not know which database it is talking to.
"""

from __future__ import annotations

from collections.abc import Sequence
from contextlib import AbstractContextManager
from typing import Any, Protocol
from uuid import UUID

from datatrust.storage.models import BatchOutcome, QuarantineRecord, RawEvent


class Repository(Protocol):
    """Everything the ingestion path needs from a store."""

    def transaction(self) -> AbstractContextManager[Any]:
        """One atomic unit of work; rolls back if the block raises."""
        ...

    def insert_raw_events(self, connection: Any, events: Sequence[RawEvent]) -> int:
        """Insert accepted events, skipping keys already present.

        Returns rows actually inserted, so the caller can derive how many were
        duplicates without keeping its own set.
        """
        ...

    def count_events_in_batch(self, connection: Any, batch_id: UUID) -> int:
        """How many raw rows this batch actually wrote, read back from storage."""
        ...

    def insert_quarantine(self, connection: Any, records: Sequence[QuarantineRecord]) -> int: ...

    def open_batch(self, connection: Any, outcome: BatchOutcome) -> None: ...

    def close_batch(self, connection: Any, outcome: BatchOutcome) -> None: ...

    def batch(self, connection: Any, batch_id: UUID) -> dict[str, Any] | None: ...

    def checkpoint_offsets(
        self,
        connection: Any,
        *,
        consumer_group: str,
        topic: str,
        offsets: dict[int, int],
    ) -> None:
        """Record the highest offset per partition whose effects are durable."""
        ...

    def durable_offsets(
        self, connection: Any, *, consumer_group: str, topic: str
    ) -> dict[int, int]: ...

    def close(self) -> None: ...


__all__ = ["Repository"]
