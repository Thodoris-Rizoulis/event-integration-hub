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


async def ensure_topic(settings: Settings) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await _retry_start(admin, "admin")
    try:
        await admin.create_topics(
            [NewTopic(settings.topic, num_partitions=settings.topic_partitions, replication_factor=1)]
        )
        log.info("created topic %s", settings.topic)
    except TopicAlreadyExistsError:
        pass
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


async def start_consumer(settings: Settings) -> AIOKafkaConsumer:
    consumer = AIOKafkaConsumer(
        settings.topic,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=settings.consumer_name,
        enable_auto_commit=False,  # we commit only after the DB transaction committed
        auto_offset_reset="earliest",
        isolation_level="read_committed",
    )
    await _retry_start(consumer, "consumer")
    return consumer
