"""Kafka adapter built on confluent-kafka.

Imported lazily: the domain layer, the unit suite, and the ``lightweight``
profile must all work without librdkafka present.

Two settings here are deliberate and load-bearing:

* ``enable.auto.commit=False``. Auto-commit moves offsets on a timer, which
  would let them advance past records whose effects were never persisted.
  The pipeline commits explicitly, after the durable write.
* ``auto.offset.reset=earliest``. A new consumer group reads the topic from
  the beginning. For a reliability platform, silently skipping history is a
  worse failure than reprocessing it, since reprocessing is idempotent.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from datatrust.config import Settings, get_settings
from datatrust.errors import TransientError
from datatrust.ingestion.broker import ConsumerRecord, TopicPartition
from datatrust.logging import get_logger

if TYPE_CHECKING:
    from confluent_kafka import Consumer as CKConsumer
    from confluent_kafka import Producer as CKProducer

logger = get_logger(__name__)


def _require_confluent() -> Any:
    try:
        import confluent_kafka
    except ImportError as exc:  # pragma: no cover - exercised only without the extra
        msg = (
            "confluent-kafka is not installed. Install it with "
            "`uv pip install 'confluent-kafka>=2.6,<3'`, or run the "
            "lightweight profile, which needs no broker."
        )
        raise ImportError(msg) from exc
    return confluent_kafka


class KafkaBroker:
    """Creates Kafka producers and consumers from settings."""

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()

    def producer(self) -> KafkaProducer:
        return KafkaProducer(self._settings)

    def consumer(self, group_id: str | None = None) -> KafkaConsumer:
        return KafkaConsumer(self._settings, group_id=group_id)

    def create_topics(self, topics: list[str], *, partitions: int | None = None) -> None:
        """Create topics, ignoring ones that already exist.

        Auto-creation is disabled on the broker, so a topic that is never
        created here fails loudly at produce time rather than appearing as an
        empty topic nobody reads.
        """
        confluent_kafka = _require_confluent()
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": self._settings.kafka_bootstrap_servers})
        existing = set(admin.list_topics(timeout=10).topics)
        wanted = [topic for topic in topics if topic not in existing]
        if not wanted:
            return

        count = partitions or self._settings.kafka_partitions
        futures = admin.create_topics(
            [
                NewTopic(
                    topic,
                    num_partitions=count,
                    replication_factor=self._settings.kafka_replication_factor,
                )
                for topic in wanted
            ]
        )
        for topic, future in futures.items():
            try:
                future.result()
                logger.info("topic_created", topic=topic, partitions=count)
            except confluent_kafka.KafkaException as exc:
                if "already exists" in str(exc).lower():
                    continue
                raise


class KafkaProducer:
    """Thin wrapper that surfaces delivery failures instead of dropping them."""

    def __init__(self, settings: Settings | None = None) -> None:
        confluent_kafka = _require_confluent()
        self._settings = settings or get_settings()
        self._failures: list[str] = []
        self._producer: CKProducer = confluent_kafka.Producer(
            {
                "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                # Wait for all in-sync replicas. On a single broker this is
                # just the leader, but it is the correct setting to ship.
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 10,
                "compression.type": "snappy",
                "retries": 5,
            }
        )

    def _on_delivery(self, error: Any, message: Any) -> None:
        if error is not None:
            # Never swallowed: a dropped produce is silent data loss, which is
            # exactly the failure mode this project exists to make visible.
            self._failures.append(str(error))
            logger.error("produce_failed", error=str(error), topic=message.topic())

    def send(self, topic: str, value: bytes, *, key: bytes | None = None) -> None:
        self._producer.produce(topic, value=value, key=key, on_delivery=self._on_delivery)
        # Serve delivery callbacks without blocking.
        self._producer.poll(0)

    def flush(self, timeout: float = 10.0) -> int:
        remaining: int = self._producer.flush(timeout)
        if self._failures:
            sample = self._failures[:3]
            count = len(self._failures)
            self._failures.clear()
            msg = f"{count} record(s) failed delivery; first errors: {sample}"
            raise TransientError(msg)
        return remaining

    def close(self) -> None:
        self.flush()


class KafkaConsumer:
    """Consumer with auto-commit disabled, so offsets move only when we say."""

    def __init__(self, settings: Settings | None = None, *, group_id: str | None = None) -> None:
        confluent_kafka = _require_confluent()
        self._settings = settings or get_settings()
        self._group_id = group_id or self._settings.kafka_consumer_group
        self._consumer: CKConsumer = confluent_kafka.Consumer(
            {
                "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                "group.id": self._group_id,
                # The single most important line in this file.
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "enable.partition.eof": False,
                "max.poll.interval.ms": 300000,
                "session.timeout.ms": 45000,
            }
        )
        self._confluent = confluent_kafka

    def subscribe(self, topics: list[str]) -> None:
        self._consumer.subscribe(topics)

    def poll(self, max_records: int, timeout: float) -> list[ConsumerRecord]:
        """Collect up to ``max_records`` within roughly ``timeout`` seconds."""
        raw = self._consumer.consume(num_messages=max_records, timeout=timeout)
        records: list[ConsumerRecord] = []
        for message in raw:
            error = message.error()
            if error is not None:
                # A broker-side error is transient by nature; raising lets the
                # caller apply its bounded retry rather than losing the batch.
                msg = f"kafka consume error: {error}"
                raise TransientError(msg)
            topic = message.topic()
            partition = message.partition()
            offset = message.offset()
            if topic is None or partition is None or offset is None:
                # Without coordinates a record cannot be checkpointed or
                # replayed, so there is no safe way to account for it.
                msg = (
                    "kafka returned a record without coordinates "
                    f"(topic={topic!r}, partition={partition!r}, offset={offset!r})"
                )
                raise TransientError(msg)

            value = message.value()
            if value is None:
                # A null value is a tombstone: a legitimate record on a
                # compacted topic marking a key as deleted. DataTrust has no
                # delete semantics in the raw evidence table, so it is routed
                # to quarantine with its coordinates intact rather than
                # crashing the consumer or being silently dropped.
                value = b""

            records.append(
                ConsumerRecord(
                    topic=topic,
                    partition=partition,
                    offset=offset,
                    key=message.key(),
                    value=value,
                    timestamp_ms=message.timestamp()[1],
                )
            )
        return records

    def commit(self, offsets: dict[TopicPartition, int]) -> None:
        if not offsets:
            return
        self._consumer.commit(
            offsets=[
                self._confluent.TopicPartition(tp.topic, tp.partition, offset)
                for tp, offset in offsets.items()
            ],
            asynchronous=False,
        )

    def committed(self, partitions: list[TopicPartition]) -> dict[TopicPartition, int]:
        if not partitions:
            return {}
        result = self._consumer.committed(
            [self._confluent.TopicPartition(tp.topic, tp.partition) for tp in partitions],
            timeout=10,
        )
        return {TopicPartition(item.topic, item.partition): max(item.offset, 0) for item in result}

    def assignment(self) -> list[TopicPartition]:
        return [TopicPartition(tp.topic, tp.partition) for tp in self._consumer.assignment()]

    def close(self) -> None:
        self._consumer.close()
