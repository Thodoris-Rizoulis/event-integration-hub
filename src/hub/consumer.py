"""Idempotent consumer: Kafka -> entity_state projection (+ ERP sync), each event applied exactly once.

Per message, in one DB transaction: insert (consumer, event_id) into processed_events; only if that row is new,
apply the side effects. The Kafka offset is committed after the DB commit, so a crash in between causes a
redelivery that the dedup row turns into a no-op.

Failures are routed by class (docs/design.md, "Failure handling"):
  poison / permanent -> DLQ;  transient -> in-place retries -> retry topic -> DLQ;
  infrastructure (our DB, producing the retry copy) -> rewind and back off, nothing is skipped.
"""

import asyncio
import json
import logging
import random
import signal
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord
from opentelemetry import trace
from opentelemetry.trace import SpanKind, Status, StatusCode
from pydantic import ValidationError

from hub.config import Settings, get_settings
from hub.db import create_pool
from hub.erp import ErpClient
from hub.errors import PermanentError
from hub.events import Event
from hub.kafka import ensure_topics, start_consumer, start_producer
from hub.telemetry import (
    context_from_headers,
    current_trace_headers,
    headers_from_kafka,
    kafka_headers,
    setup_telemetry,
    shutdown_telemetry,
)

log = logging.getLogger(__name__)
tracer = trace.get_tracer("hub.consumer")

# Our own infrastructure is down: retrying the message elsewhere would only burn its retries.
INFRA_ERRORS: tuple[type[BaseException], ...] = (
    OSError,
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
)

H_ATTEMPT = "x-attempt"  # how many times the message went through the retry topic
H_NOT_BEFORE = "x-not-before"  # epoch ms; the retry consumer waits until then
H_ERROR_TYPE = "x-error-type"
H_ERROR = "x-error"
H_ORIGINAL_TOPIC = "x-original-topic"
H_ORIGINAL_PARTITION = "x-original-partition"
H_ORIGINAL_OFFSET = "x-original-offset"
H_FIRST_FAILED_AT = "x-first-failed-at"
_KEEP_FIRST = (H_ORIGINAL_TOPIC, H_ORIGINAL_PARTITION, H_ORIGINAL_OFFSET, H_FIRST_FAILED_AT)


class PoisonMessage(Exception):
    """The message itself is broken (not JSON, not an envelope)."""


class EventProcessor:
    def __init__(self, pool: asyncpg.Pool, consumer_name: str, erp: ErpClient | None = None):
        self.pool = pool
        self.consumer_name = consumer_name
        self.erp = erp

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
        # Side effect 1: latest state per entity. Older events (out of order) are counted but don't overwrite.
        is_latest = await conn.fetchval(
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
            RETURNING last_event_id = $3
            """,
            event.source,
            event.subject,
            event.event_id,
            event.type,
            event.occurred_at,
            event.data,
        )
        # Side effect 2: sync customers to the ERP. It cannot join our transaction, so it gets the event id as
        # idempotency key: if we fail after it succeeded, the retry is answered from its idempotency store.
        # A failure here rolls back the dedup row too, so the event is retried, not lost.
        kind, _, entity_id = event.subject.partition(":")
        if self.erp is not None and is_latest and kind == "customer" and entity_id:
            await self.erp.upsert_customer(entity_id, event.data, str(event.event_id))


@dataclass
class RetryPolicy:
    in_place_attempts: int = 3
    in_place_base_s: float = 0.2
    max_redeliveries: int = 3
    base_s: float = 2.0
    max_delay_s: float = 60.0

    @classmethod
    def from_settings(cls, s: Settings) -> "RetryPolicy":
        return cls(s.retry_in_place_attempts, s.retry_in_place_base_s, s.retry_max_redeliveries,
                   s.retry_base_s, s.retry_max_delay_s)

    def _backoff(self, base: float, attempt: int) -> float:
        # Exponential backoff with "full jitter": uniform(0, min(cap, base * 2^(n-1))).
        return random.uniform(0, min(self.max_delay_s, base * 2 ** (attempt - 1)))

    def in_place_delay(self, attempt: int) -> float:
        return self._backoff(self.in_place_base_s, attempt)

    def redelivery_delay(self, attempt: int) -> float:
        return self._backoff(self.base_s, attempt)


# topic, key, value, headers -> produced and acked
Forward = Callable[[str, bytes | None, bytes, list[tuple[str, bytes]]], Awaitable[None]]


def producer_forward(producer: AIOKafkaProducer) -> Forward:
    async def forward(topic: str, key: bytes | None, value: bytes, headers: list[tuple[str, bytes]]) -> None:
        await producer.send_and_wait(topic, key=key, value=value, headers=headers)

    return forward


def decode(record: ConsumerRecord) -> Event:
    try:
        return Event.model_validate(json.loads(record.value))
    except (TypeError, ValueError, ValidationError) as exc:
        raise PoisonMessage(f"undecodable message: {exc}") from exc


class MessageHandler:
    """Handles one Kafka record: process with retries, or forward it to the retry topic / DLQ.

    Returns normally when the record may be committed. Raises only for infrastructure errors, in which case the
    caller must not commit and must try the record again later.
    """

    def __init__(self, processor: EventProcessor, forward: Forward, policy: RetryPolicy,
                 retry_topic: str, dlq_topic: str,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 clock: Callable[[], float] = time.time):
        self.processor = processor
        self.forward = forward
        self.policy = policy
        self.retry_topic = retry_topic
        self.dlq_topic = dlq_topic
        self.sleep = sleep
        self.clock = clock

    async def handle(self, record: ConsumerRecord) -> str:
        headers = headers_from_kafka(record.headers)
        attempt = int(headers.get(H_ATTEMPT, "0"))
        if H_NOT_BEFORE in headers:  # retry topic: wait for the scheduled time
            wait = int(headers[H_NOT_BEFORE]) / 1000 - self.clock()
            if wait > 0:
                await self.sleep(wait)

        parent = context_from_headers(headers)
        with tracer.start_as_current_span(f"{record.topic} process", context=parent, kind=SpanKind.CONSUMER) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.kafka.partition", record.partition)
            span.set_attribute("messaging.kafka.offset", record.offset)
            span.set_attribute("retry.attempt", attempt)
            try:
                event = decode(record)
                span.set_attribute("event.id", str(event.event_id))
                applied = await self._process_in_place(event)
            except INFRA_ERRORS:
                raise
            except (PoisonMessage, PermanentError) as exc:
                return await self._route(record, headers, attempt, exc, self.dlq_topic, span)
            except Exception as exc:
                target = self.dlq_topic if attempt >= self.policy.max_redeliveries else self.retry_topic
                return await self._route(record, headers, attempt, exc, target, span)
            span.set_attribute("event.duplicate", not applied)
            log.info("%s %s %s", "applied" if applied else "duplicate", event.event_id, event.type)
            return "applied" if applied else "duplicate"

    async def _process_in_place(self, event: Event) -> bool:
        attempts = max(1, self.policy.in_place_attempts)
        for n in range(1, attempts + 1):
            try:
                return await self.processor.process(event)
            except (PermanentError, *INFRA_ERRORS):
                raise
            except Exception as exc:
                if n == attempts:
                    raise
                delay = self.policy.in_place_delay(n)
                log.warning("event %s failed (%s), in-place retry %d in %.2fs", event.event_id, exc, n, delay)
                await self.sleep(delay)
        raise AssertionError("unreachable")

    async def _route(self, record: ConsumerRecord, headers: dict[str, str], attempt: int, exc: Exception,
                     target: str, span: trace.Span) -> str:
        out = {k: v for k, v in headers.items() if k in _KEEP_FIRST}
        out.setdefault(H_ORIGINAL_TOPIC, record.topic)
        out.setdefault(H_ORIGINAL_PARTITION, str(record.partition))
        out.setdefault(H_ORIGINAL_OFFSET, str(record.offset))
        out.setdefault(H_FIRST_FAILED_AT, str(int(self.clock() * 1000)))
        out[H_ERROR_TYPE] = type(exc).__name__
        out[H_ERROR] = str(exc)[:500]
        if target == self.retry_topic:
            out[H_ATTEMPT] = str(attempt + 1)
            out[H_NOT_BEFORE] = str(int((self.clock() + self.policy.redelivery_delay(attempt + 1)) * 1000))
        else:
            out[H_ATTEMPT] = str(attempt)
        out.update(current_trace_headers())  # keep retries and dead letters in the same trace

        # Must be acked before the caller commits the original offset. If this fails it raises an infra error
        # (OSError/Kafka error), the record is not committed and will be tried again.
        try:
            await self.forward(target, record.key, record.value, kafka_headers(out))
        except Exception as fwd_exc:
            raise ConnectionError(f"could not forward to {target}: {fwd_exc!r}") from fwd_exc

        outcome = "dlq" if target == self.dlq_topic else "retry"
        span.set_attribute("event.outcome", outcome)
        span.set_status(Status(StatusCode.ERROR, f"{type(exc).__name__}: {exc}"))
        log.warning("%s -> %s (attempt %s): %s: %s", record.offset, target, out[H_ATTEMPT], type(exc).__name__, exc)
        return outcome


async def consume(consumer: AIOKafkaConsumer, handler: MessageHandler, stop: asyncio.Event, max_records: int) -> None:
    failures = 0
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=500, max_records=max_records)
        for tp, records in batches.items():
            done_offset: int | None = None
            for record in records:
                try:
                    await handler.handle(record)
                except Exception:
                    # Infrastructure is down: don't skip. Commit what is done, rewind, back off, retry.
                    failures += 1
                    delay = min(30.0, 0.5 * 2**failures) * random.uniform(0.5, 1.0)
                    log.exception("infrastructure error at %s offset %d, retry in %.1fs", tp, record.offset, delay)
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

    async def sleep_or_stop(seconds: float) -> None:
        try:
            await asyncio.wait_for(stop.wait(), timeout=seconds)
        except TimeoutError:
            pass

    await ensure_topics(settings)
    pool = await create_pool(settings.database_url)
    erp = ErpClient(settings.erp_url, settings.erp_timeout_s) if settings.erp_url else None
    producer = await start_producer(settings)
    main_consumer = await start_consumer(settings, settings.topic, settings.consumer_name)
    retry_consumer = await start_consumer(settings, settings.retry_topic, f"{settings.consumer_name}-retry")
    try:
        # Same processor (same dedup name) for both loops: an event is applied once, whichever loop gets it.
        handler = MessageHandler(
            EventProcessor(pool, settings.consumer_name, erp),
            producer_forward(producer),
            RetryPolicy.from_settings(settings),
            settings.retry_topic,
            settings.dlq_topic,
            sleep=sleep_or_stop,
        )
        log.info("consumer %s started (erp=%s)", settings.consumer_name, settings.erp_url or "off")
        await asyncio.gather(
            consume(main_consumer, handler, stop, settings.consumer_max_records),
            consume(retry_consumer, handler, stop, settings.consumer_max_records),
        )
    finally:
        await main_consumer.stop()
        await retry_consumer.stop()
        await producer.stop()
        if erp is not None:
            await erp.close()
        await pool.close()
        shutdown_telemetry()


if __name__ == "__main__":
    asyncio.run(main())
