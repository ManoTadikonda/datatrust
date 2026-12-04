"""An in-process broker with Kafka's offset semantics.

Used by the test suite and by the ``lightweight`` profile. It is deliberately
faithful about the parts that matter to correctness:

* Each partition is an append-only log indexed by offset.
* A consumer's *position* (where it reads next) is separate from its
  *committed offset* (what a restart would resume from). Conflating the two
  hides the exact bug this project exists to catch.
* ``seek_to_committed`` models a restart: the position snaps back to the last
  commit, replaying anything processed but not yet committed.

It is not a Kafka replacement: no replication, no rebalancing, no group
coordination beyond a single member.
"""

from __future__ import annotations

import threading
from collections import defaultdict

from datatrust.errors import DataTrustError
from datatrust.ingestion.broker import ConsumerRecord, TopicPartition


class UnknownTopicError(DataTrustError):
    """A topic was used before it was created.

    Auto-creation is disabled in the Compose stack too: a typo in a topic name
    should fail loudly, not silently create an empty topic nobody reads.
    """


class MemoryBroker:
    """A thread-safe, in-process stand-in for Kafka."""

    def __init__(self, *, default_partitions: int = 1) -> None:
        self._lock = threading.RLock()
        self._default_partitions = default_partitions
        self._logs: dict[TopicPartition, list[ConsumerRecord]] = {}
        self._partition_counts: dict[str, int] = {}
        self._committed: dict[str, dict[TopicPartition, int]] = defaultdict(dict)

    # -- administration -----------------------------------------------------

    def create_topics(self, topics: list[str], *, partitions: int = 1) -> None:
        with self._lock:
            for topic in topics:
                if topic in self._partition_counts:
                    continue
                self._partition_counts[topic] = partitions
                for index in range(partitions):
                    self._logs[TopicPartition(topic, index)] = []

    def topics(self) -> list[str]:
        with self._lock:
            return sorted(self._partition_counts)

    def partitions_for(self, topic: str) -> list[TopicPartition]:
        with self._lock:
            self._require_topic(topic)
            return [TopicPartition(topic, i) for i in range(self._partition_counts[topic])]

    def log_size(self, topic_partition: TopicPartition) -> int:
        with self._lock:
            return len(self._logs.get(topic_partition, []))

    def total_records(self, topic: str) -> int:
        with self._lock:
            self._require_topic(topic)
            return sum(len(self._logs[tp]) for tp in self._logs if tp.topic == topic)

    # -- factories ----------------------------------------------------------

    def producer(self) -> MemoryProducer:
        return MemoryProducer(self)

    def consumer(self, group_id: str) -> MemoryConsumer:
        return MemoryConsumer(self, group_id)

    # -- internals used by the producer/consumer ----------------------------

    def _require_topic(self, topic: str) -> None:
        if topic not in self._partition_counts:
            msg = f"unknown topic {topic!r}; create it first"
            raise UnknownTopicError(msg)

    def _append(self, topic: str, value: bytes, key: bytes | None) -> ConsumerRecord:
        with self._lock:
            self._require_topic(topic)
            partition = self._partition_for(topic, key)
            topic_partition = TopicPartition(topic, partition)
            log = self._logs[topic_partition]
            record = ConsumerRecord(
                topic=topic,
                partition=partition,
                offset=len(log),
                key=key,
                value=value,
            )
            log.append(record)
            return record

    def _partition_for(self, topic: str, key: bytes | None) -> int:
        count = self._partition_counts[topic]
        if count == 1:
            return 0
        if key is None:
            # Kafka round-robins keyless records; we hash the log length so the
            # choice stays deterministic for a given produce order.
            total = sum(len(self._logs[TopicPartition(topic, i)]) for i in range(count))
            return total % count
        # Same intent as Kafka's default partitioner: a key always lands in the
        # same partition, so per-entity ordering holds.
        return _stable_hash(key) % count

    def _read(
        self, topic_partition: TopicPartition, position: int, limit: int
    ) -> list[ConsumerRecord]:
        with self._lock:
            log = self._logs.get(topic_partition, [])
            return list(log[position : position + limit])

    def _commit(self, group_id: str, offsets: dict[TopicPartition, int]) -> None:
        with self._lock:
            self._committed[group_id].update(offsets)

    def _committed_for(
        self, group_id: str, partitions: list[TopicPartition]
    ) -> dict[TopicPartition, int]:
        with self._lock:
            stored = self._committed[group_id]
            return {tp: stored.get(tp, 0) for tp in partitions}


class MemoryProducer:
    """Produces into a :class:`MemoryBroker`."""

    def __init__(self, broker: MemoryBroker) -> None:
        self._broker = broker
        self._closed = False
        self.sent = 0

    def send(self, topic: str, value: bytes, *, key: bytes | None = None) -> None:
        if self._closed:
            msg = "producer is closed"
            raise RuntimeError(msg)
        self._broker._append(topic, value, key)
        self.sent += 1

    def flush(
        self,
        timeout: float = 10.0,  # noqa: ARG002 - required by the Producer protocol
    ) -> int:
        # Appends are synchronous, so nothing is ever outstanding.
        return 0

    def close(self) -> None:
        self._closed = True


class MemoryConsumer:
    """Consumes from a :class:`MemoryBroker` with explicit offset control."""

    def __init__(self, broker: MemoryBroker, group_id: str) -> None:
        self._broker = broker
        self._group_id = group_id
        self._assignment: list[TopicPartition] = []
        # Where the next poll reads. Distinct from the committed offset.
        self._positions: dict[TopicPartition, int] = {}
        self._closed = False

    def subscribe(self, topics: list[str]) -> None:
        assignment: list[TopicPartition] = []
        for topic in topics:
            assignment.extend(self._broker.partitions_for(topic))
        self._assignment = sorted(assignment)
        committed = self._broker._committed_for(self._group_id, self._assignment)
        # A fresh subscription resumes from the committed offset, exactly as a
        # restarted consumer would.
        self._positions = dict(committed)

    def poll(
        self,
        max_records: int,
        timeout: float = 0.0,  # noqa: ARG002 - required by the Consumer protocol
    ) -> list[ConsumerRecord]:
        if self._closed:
            msg = "consumer is closed"
            raise RuntimeError(msg)
        if max_records < 1:
            msg = "max_records must be positive"
            raise ValueError(msg)

        collected: list[ConsumerRecord] = []
        # Round-robin across partitions so one busy partition cannot starve
        # the others out of a batch.
        for topic_partition in self._assignment:
            if len(collected) >= max_records:
                break
            remaining = max_records - len(collected)
            position = self._positions.get(topic_partition, 0)
            records = self._broker._read(topic_partition, position, remaining)
            if records:
                collected.extend(records)
                self._positions[topic_partition] = position + len(records)
        return collected

    def commit(self, offsets: dict[TopicPartition, int]) -> None:
        self._broker._commit(self._group_id, offsets)

    def committed(self, partitions: list[TopicPartition]) -> dict[TopicPartition, int]:
        return self._broker._committed_for(self._group_id, partitions)

    def assignment(self) -> list[TopicPartition]:
        return list(self._assignment)

    def position(self, topic_partition: TopicPartition) -> int:
        """Where the next poll will read. Test and diagnostic aid."""
        return self._positions.get(topic_partition, 0)

    def seek_to_committed(self) -> None:
        """Model a consumer restart.

        The read position snaps back to the last committed offset, so anything
        processed but not committed is delivered again. This is how the test
        suite stages the crash-in-the-window case without killing a process.
        """
        self._positions = dict(self._broker._committed_for(self._group_id, self._assignment))

    def close(self) -> None:
        self._closed = True


def _stable_hash(key: bytes) -> int:
    """FNV-1a.

    Python's ``hash`` is salted per process, which would make partition
    assignment differ between runs and break reproducibility.
    """
    value = 0xCBF29CE484222325
    for byte in key:
        value ^= byte
        value = (value * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return value
