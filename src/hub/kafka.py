"""Kafka helpers (aiokafka)."""

import asyncio
import logging

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import KafkaConnectionError, TopicAlreadyExistsError

from hub.config import Settings

log = logging.getLogger(__name__)


async def _retry_start(client, what: str, attempts: int = 60) -> None:
    for attempt in range(attempts):
        try:
            await client.start()
            return
        except KafkaConnectionError as exc:
            log.warning("kafka not ready for %s (%s), retry %d", what, exc, attempt)
            await asyncio.sleep(1)
    raise SystemExit(f"kafka never became ready for {what}")


async def ensure_topics(settings: Settings) -> None:
    """Create the main, retry and dead-letter topics if they don't exist."""
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await _retry_start(admin, "admin")
    try:
        existing = set(await admin.list_topics())
        wanted = [
            NewTopic(name, num_partitions=settings.topic_partitions, replication_factor=1)
            for name in (settings.topic, settings.retry_topic, settings.dlq_topic)
            if name not in existing
        ]
        if wanted:
            try:
                await admin.create_topics(wanted)
                log.info("created topics %s", [t.name for t in wanted])
            except TopicAlreadyExistsError:
                pass  # another service created them at the same time
    finally:
        await admin.close()


async def start_producer(settings: Settings) -> AIOKafkaProducer:
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        acks="all",
        enable_idempotence=True,  # no duplicates from producer-side retries
        linger_ms=5,
    )
    await _retry_start(producer, "producer")
    return producer


def new_consumer(settings: Settings, group_id: str) -> AIOKafkaConsumer:
    """Not started yet: subscribe() it (with a rebalance listener), then `await start_client(consumer)`."""
    return AIOKafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=group_id,
        enable_auto_commit=False,  # we commit only after the DB transaction committed
        auto_offset_reset="earliest",
        isolation_level="read_committed",
    )


async def start_client(client, what: str = "consumer") -> None:
    await _retry_start(client, what)


async def start_consumer(settings: Settings, topic: str, group_id: str) -> AIOKafkaConsumer:
    consumer = new_consumer(settings, group_id)
    consumer.subscribe([topic])
    await _retry_start(consumer, "consumer")
    return consumer
