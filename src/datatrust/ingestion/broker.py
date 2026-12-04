"""Broker-agnostic interfaces for producing and consuming events.

The pipeline depends on these protocols, never on ``confluent_kafka``. Two
things fall out of that:

* The processing loop, which is where the correctness argument lives, can be
  tested exhaustively in-process — including crash-in-the-window scenarios
  that are awkward to stage against a real broker.
* The ``lightweight`` profile can swap in an embedded log on a machine that
  cannot spare the RAM for Kafka, without the domain code noticing.

Offsets are modelled explicitly rather than hidden behind auto-commit. The
whole correctness story is *when* offsets move relative to the durable write,
so that moment has to be something the pipeline controls.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable


@dataclass(frozen=True, slots=True, order=True)
class TopicPartition:
    """A partition of a topic. Hashable so it can key offset maps."""

    topic: str
    partition: int

    def __str__(self) -> str:
        return f"{self.topic}[{self.partition}]"


@dataclass(frozen=True, slots=True)
class ConsumerRecord:
    """One record as read from the broker.

    ``value`` stays raw bytes. An event can be unreadable precisely because it
    is malformed, and quarantine needs the original bytes as evidence, so
    decoding is the pipeline's job and is allowed to fail.
    """

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    timestamp_ms: int | None = None

    @property
    def topic_partition(self) -> TopicPartition:
        return TopicPartition(self.topic, self.partition)


@runtime_checkable
class Producer(Protocol):
    """Publishes events to a topic."""

    def send(self, topic: str, value: bytes, *, key: bytes | None = None) -> None:
        """Queue a record for delivery."""
        ...

    def flush(self, timeout: float = 10.0) -> int:
        """Block until queued records are delivered.

        Returns the number still undelivered, so a caller can tell the
        difference between "all sent" and "gave up waiting".
        """
        ...

    def close(self) -> None: ...


@runtime_checkable
class Consumer(Protocol):
    """Reads events from one or more topics as a member of a consumer group."""

    def subscribe(self, topics: list[str]) -> None: ...

    def poll(self, max_records: int, timeout: float) -> list[ConsumerRecord]:
        """Fetch up to ``max_records``, waiting at most ``timeout`` seconds."""
        ...

    def commit(self, offsets: dict[TopicPartition, int]) -> None:
        """Commit positions.

        The value is the *next* offset to read, matching Kafka's convention,
        so committing after processing offset N means committing N+1.
        """
        ...

    def committed(self, partitions: list[TopicPartition]) -> dict[TopicPartition, int]:
        """Last committed position per partition."""
        ...

    def assignment(self) -> list[TopicPartition]: ...

    def close(self) -> None: ...


@runtime_checkable
class Broker(Protocol):
    """Factory for producers and consumers, plus topic administration."""

    def producer(self) -> Producer: ...

    def consumer(self, group_id: str) -> Consumer: ...

    def create_topics(self, topics: list[str], *, partitions: int = 1) -> None: ...
