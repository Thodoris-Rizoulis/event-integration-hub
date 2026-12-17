"""Idempotent consumer: Kafka -> entity_state projection, each event applied exactly once.

Per message, in one DB transaction: insert (consumer, event_id) into processed_events; only if that row is new,
apply the side effect. The Kafka offset is committed after the DB commit, so a crash in between causes a
redelivery that the dedup row turns into a no-op.
"""

import asyncio
import json
import logging
import random
import signal

import asyncpg
from aiokafka import AIOKafkaConsumer, ConsumerRecord
from opentelemetry import trace
from opentelemetry.trace import SpanKind
from pydantic import ValidationError

from hub.config import Settings, get_settings
from hub.db import create_pool
from hub.events import Event
from hub.kafka import ensure_topic, start_consumer
from hub.telemetry import context_from_headers, headers_from_kafka, setup_telemetry, shutdown_telemetry

log = logging.getLogger(__name__)
tracer = trace.get_tracer("hub.consumer")


class EventProcessor:
    def __init__(self, pool: asyncpg.Pool, consumer_name: str):
        self.pool = pool
        self.consumer_name = consumer_name

    async def process(self, event: Event) -> bool:
        """Apply the event once. Returns True if applied now, False if it was a duplicate."""
        async with self.pool.acquire() as conn, conn.transaction():
            first_time = await conn.fetchval(
                """
                INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)
                ON CONFLICT DO NOTHING
                RETURNING true
                """,
                self.consumer_name,
                event.event_id,
            )
            if not first_time:
                return False
            await self._apply(conn, event)
            return True

    async def _apply(self, conn: asyncpg.Connection, event: Event) -> None:
        # Side effect: keep the latest state per entity. Older events (out of order) are counted
        # but do not overwrite newer data.
        await conn.execute(
            """
            INSERT INTO entity_state (source, subject, last_event_id, last_type, last_occurred_at, data)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (source, subject) DO UPDATE SET
                applied_events   = entity_state.applied_events + 1,
                updated_at       = now(),
                last_event_id    = CASE WHEN EXCLUDED.last_occurred_at >= entity_state.last_occurred_at
                                        THEN EXCLUDED.last_event_id ELSE entity_state.last_event_id END,
                last_type        = CASE WHEN EXCLUDED.last_occurred_at >= entity_state.last_occurred_at
                                        THEN EXCLUDED.last_type ELSE entity_state.last_type END,
                data             = CASE WHEN EXCLUDED.last_occurred_at >= entity_state.last_occurred_at
                                        THEN EXCLUDED.data ELSE entity_state.data END,
                last_occurred_at = GREATEST(entity_state.last_occurred_at, EXCLUDED.last_occurred_at)
            """,
            event.source,
            event.subject,
            event.event_id,
            event.type,
            event.occurred_at,
            event.data,
        )


async def handle_record(processor: EventProcessor, record: ConsumerRecord) -> None:
    parent = context_from_headers(headers_from_kafka(record.headers))
    with tracer.start_as_current_span(f"{record.topic} process", context=parent, kind=SpanKind.CONSUMER) as span:
        span.set_attribute("messaging.system", "kafka")
        span.set_attribute("messaging.kafka.partition", record.partition)
        span.set_attribute("messaging.kafka.offset", record.offset)
        try:
            event = Event.model_validate(json.loads(record.value))
        except (ValueError, ValidationError):
            # Cannot be retried into success. M2 sends these to a DLQ; for now log loudly and move on.
            log.error("undecodable message at %s:%d@%d, skipping", record.topic, record.partition, record.offset)
            span.set_attribute("event.poison", True)
            return
        span.set_attribute("event.id", str(event.event_id))
        applied = await processor.process(event)
        span.set_attribute("event.duplicate", not applied)
        log.info("%s %s %s", "applied" if applied else "duplicate", event.event_id, event.type)


async def consume(consumer: AIOKafkaConsumer, processor: EventProcessor, stop: asyncio.Event, max_records: int) -> None:
    failures = 0
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=500, max_records=max_records)
        for tp, records in batches.items():
            done_offset: int | None = None
            for record in records:
                try:
                    await handle_record(processor, record)
                except Exception:
                    # Don't skip: commit what is done, rewind to the failed record, back off, retry.
                    failures += 1
                    delay = min(30.0, 0.5 * 2**failures) * random.uniform(0.5, 1.0)
                    log.exception("processing failed at offset %d, retry in %.1fs", record.offset, delay)
                    if done_offset is not None:
                        await consumer.commit({tp: done_offset})
                    consumer.seek(tp, record.offset)
                    await asyncio.sleep(delay)
                    break
                failures = 0
                done_offset = record.offset + 1
            else:
                if done_offset is not None:
                    await consumer.commit({tp: done_offset})


async def main(settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    logging.basicConfig(level=logging.INFO)
    setup_telemetry("hub-consumer")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass

    await ensure_topic(settings)
    pool = await create_pool(settings.database_url)
    consumer = await start_consumer(settings)
    try:
        log.info("consumer %s started", settings.consumer_name)
        await consume(consumer, EventProcessor(pool, settings.consumer_name), stop, settings.consumer_max_records)
    finally:
        await consumer.stop()
        await pool.close()
        shutdown_telemetry()


if __name__ == "__main__":
    asyncio.run(main())
