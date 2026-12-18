"""Outbox relay: polls unpublished outbox rows and publishes them to Kafka (at-least-once).

One iteration, inside one DB transaction:
  1. SELECT a batch FOR UPDATE SKIP LOCKED (several relays never take the same rows),
  2. publish every row and wait for all acks,
  3. mark them published and commit.
If publishing fails the transaction rolls back and the rows are retried with backoff.
If the process dies after the acks but before the commit, the rows are published again:
duplicates are expected downstream and the consumer drops them.

The batch size adapts to the lag (AdaptiveBatch): small batches when the outbox is nearly empty (short
transactions, low latency), doubling while batches come back full (fewer round trips, bigger Kafka batches),
halving when a batch takes longer than the target or the backlog is gone.
"""

import asyncio
import json
import logging
import random
import signal
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaProducer
from opentelemetry import trace
from opentelemetry.trace import SpanKind

from hub import metrics
from hub.backpressure import Limits, OutboxMonitor
from hub.config import Settings, get_settings
from hub.db import create_pool
from hub.kafka import ensure_topics, start_producer
from hub.telemetry import (
    context_from_headers,
    current_trace_headers,
    kafka_headers,
    quiet,
    setup_telemetry,
    shutdown_telemetry,
)

log = logging.getLogger(__name__)
tracer = trace.get_tracer("hub.relay")


@dataclass(frozen=True)
class OutboxRow:
    event_id: UUID
    kafka_key: str
    payload: dict[str, Any]
    trace_headers: dict[str, str]
    waited_s: float = 0.0  # time in the outbox, measured by the DB clock


Publisher = Callable[[list[OutboxRow]], Awaitable[None]]


class AdaptiveBatch:
    """Batch size between min_size and max_size, driven by how full and how slow the last batch was."""

    def __init__(self, min_size: int, max_size: int, target_s: float = 1.0):
        if not 0 < min_size <= max_size:
            raise ValueError("need 0 < min_size <= max_size")
        self.min_size = min_size
        self.max_size = max_size
        self.target_s = target_s
        self.size = min_size

    def update(self, published: int, took_s: float) -> int:
        if took_s > self.target_s:  # Kafka or the DB is slow: smaller transactions
            self.size = max(self.min_size, self.size // 2)
        elif published >= self.size:  # full batch: more is waiting
            self.size = min(self.max_size, self.size * 2)
        else:  # backlog drained
            self.size = max(self.min_size, self.size // 2)
        return self.size


class Relay:
    def __init__(self, pool: asyncpg.Pool, publish: Publisher, batch: AdaptiveBatch | int = 100,
                 clock: Callable[[], float] = time.monotonic):
        self.pool = pool
        self.publish = publish
        self.batch = batch if isinstance(batch, AdaptiveBatch) else AdaptiveBatch(batch, batch)
        self.clock = clock

    @property
    def batch_size(self) -> int:
        return self.batch.size

    async def run_once(self) -> int:
        """Publish one batch. Returns how many rows were published (0 = outbox empty)."""
        started = self.clock()
        try:
            with quiet():  # no trace for the polling query; the publish spans join each event's own trace
                published = await self._publish_batch(self.batch.size)
        except Exception:
            metrics.RELAY_FAILURES.inc()
            raise
        took = self.clock() - started
        self.batch.update(published, took)
        metrics.RELAY_BATCH_SIZE.set(self.batch.size)
        if published:
            metrics.RELAY_PUBLISHED.inc(published)
            metrics.RELAY_PUBLISH_SECONDS.observe(took)
        return published

    async def _publish_batch(self, limit: int) -> int:
        rows: list[OutboxRow] = []
        try:
            async with self.pool.acquire() as conn, conn.transaction():
                records = await conn.fetch(
                    """
                    SELECT event_id, kafka_key, payload, trace_headers,
                           extract(epoch FROM now() - created_at)::float8 AS waited_s
                    FROM outbox
                    WHERE published_at IS NULL
                    ORDER BY created_at
                    LIMIT $1
                    FOR UPDATE SKIP LOCKED
                    """,
                    limit,
                )
                if not records:
                    return 0
                rows = [OutboxRow(**dict(r)) for r in records]
                await self.publish(rows)  # raises -> rollback, rows stay unpublished
                await conn.execute(
                    "UPDATE outbox SET published_at = now(), publish_attempts = publish_attempts + 1 "
                    "WHERE event_id = ANY($1::uuid[])",
                    [r.event_id for r in rows],
                )
            for r in rows:
                metrics.OUTBOX_DELAY.observe(r.waited_s)
            return len(rows)
        except Exception:
            if rows:
                async with self.pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE outbox SET publish_attempts = publish_attempts + 1 WHERE event_id = ANY($1::uuid[])",
                        [r.event_id for r in rows],
                    )
            raise

    async def run(self, stop: asyncio.Event, poll_interval: float = 0.2, max_backoff: float = 30.0) -> None:
        failures = 0
        while not stop.is_set():
            try:
                published = await self.run_once()
                failures = 0
            except Exception:
                failures += 1
                delay = min(max_backoff, 0.5 * 2**failures) * random.uniform(0.5, 1.0)  # backoff + jitter
                log.exception("publish failed (%d in a row), retrying in %.1fs", failures, delay)
                await _sleep_or_stop(stop, delay)
                continue
            if published:
                log.info("published %d events (next batch %d)", published, self.batch.size)
            else:
                await _sleep_or_stop(stop, poll_interval)  # empty outbox: don't hammer the DB


async def watch_outbox(pool: asyncpg.Pool, stop: asyncio.Event, every_s: float = 5.0) -> None:
    """Keep the outbox gauges current (the relay is the one service that always has the outbox in view)."""
    monitor = OutboxMonitor(pool, Limits(max_backlog=1_000_000, refresh_s=0))
    while not stop.is_set():
        try:
            with quiet():
                lag = await monitor.lag()
            metrics.OUTBOX_BACKLOG.set(lag.backlog)
            metrics.OUTBOX_OLDEST_AGE.set(lag.oldest_age_s)
        except Exception as exc:
            log.warning("could not read outbox lag: %r", exc)
        await _sleep_or_stop(stop, every_s)


async def _sleep_or_stop(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


def kafka_publisher(producer: AIOKafkaProducer, topic: str) -> Publisher:
    async def publish(rows: list[OutboxRow]) -> None:
        futures = []
        for row in rows:
            parent = context_from_headers(row.trace_headers)
            with tracer.start_as_current_span(f"{topic} publish", context=parent, kind=SpanKind.PRODUCER) as span:
                span.set_attribute("messaging.system", "kafka")
                span.set_attribute("messaging.destination.name", topic)
                span.set_attribute("event.id", str(row.event_id))
                futures.append(
                    await producer.send(
                        topic,
                        key=row.kafka_key.encode(),
                        value=json.dumps(row.payload).encode(),
                        headers=kafka_headers(current_trace_headers()),
                    )
                )
        await asyncio.gather(*futures)  # wait for every broker ack before marking published

    return publish


async def main(settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    logging.basicConfig(level=logging.INFO)
    setup_telemetry("hub-relay")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass

    await ensure_topics(settings)
    pool = await create_pool(settings.database_url)
    producer = await start_producer(settings)
    try:
        batch = AdaptiveBatch(settings.relay_batch_min, settings.relay_batch_max, settings.relay_target_publish_s)
        relay = Relay(pool, kafka_publisher(producer, settings.topic), batch)
        metrics.serve(settings.metrics_port)
        log.info("relay started")
        await asyncio.gather(relay.run(stop, settings.relay_poll_interval_s), watch_outbox(pool, stop))
    finally:
        await producer.stop()
        await pool.close()
        shutdown_telemetry()


if __name__ == "__main__":
    asyncio.run(main())
