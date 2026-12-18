"""Idempotent consumer: Kafka -> entity_state projection (+ ERP sync), each event applied exactly once.

Per message, in one DB transaction: insert (consumer, event_id) into processed_events; only if that row is new,
apply the side effects. The Kafka offset is committed after the DB commit, so a crash in between causes a
redelivery that the dedup row turns into a no-op.

Backpressure: one bounded queue and one worker per partition; a full queue pause()s its partition
(PartitionedConsumer below).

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
from datetime import UTC, datetime

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener, ConsumerRecord, TopicPartition
from opentelemetry import trace
from opentelemetry.trace import SpanKind, Status, StatusCode
from pydantic import ValidationError

from hub import metrics
from hub.config import Settings, get_settings
from hub.db import create_pool
from hub.erp import ErpClient
from hub.errors import PermanentError
from hub.events import Event
from hub.kafka import ensure_topics, new_consumer, start_client, start_producer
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
        # Events that came *from* the ERP are never written back to it (no sync loops).
        kind, _, entity_id = event.subject.partition(":")
        if self.erp is not None and is_latest and kind == "customer" and entity_id and event.source != "erp":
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
        started = time.perf_counter()
        with tracer.start_as_current_span(f"{record.topic} process", context=parent, kind=SpanKind.CONSUMER) as span:
            outcome = await self._handle(record, headers, attempt, span)
            metrics.CONSUMED.labels(record.topic, outcome).inc()
            metrics.PROCESS_SECONDS.labels(record.topic).observe(time.perf_counter() - started,
                                                                 exemplar=metrics.exemplar())
            return outcome

    async def _handle(self, record: ConsumerRecord, headers: dict[str, str], attempt: int, span: trace.Span) -> str:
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
        if applied:  # webhook received / item polled -> applied, the latency that matters to users
            metrics.END_TO_END.labels(event.source).observe(
                (datetime.now(UTC) - event.received_at).total_seconds(), exemplar=metrics.exemplar())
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
                metrics.IN_PLACE_RETRIES.inc()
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
        if outcome == "dlq":
            metrics.DLQ.labels(type(exc).__name__).inc()
        span.set_attribute("event.outcome", outcome)
        span.set_status(Status(StatusCode.ERROR, f"{type(exc).__name__}: {exc}"))
        log.warning("%s -> %s (attempt %s): %s: %s", record.offset, target, out[H_ATTEMPT], type(exc).__name__, exc)
        return outcome


# --- Kafka loop: one fetcher, one worker per partition, bounded queues with pause()/resume() ---------------------


@dataclass
class _Partition:
    tp: TopicPartition
    queue: asyncio.Queue
    task: asyncio.Task | None = None
    done_offset: int | None = None  # next offset to commit (last handled + 1)
    committed_offset: int | None = None
    rewind_to: int | None = None  # after a seek: drop stale prefetched records until this offset comes back
    paused: bool = False
    failures: int = 0
    last_commit: float = 0.0


class PartitionedConsumer(ConsumerRebalanceListener):
    """Backpressure for the consumer.

    A fetcher calls `getmany()` and puts records into one bounded in-process queue per partition; one worker task per
    partition handles them in order (partitions run in parallel, order within a partition is kept). When a queue
    reaches `queue_size` (the downstream is slow), the fetcher `pause()`s that partition: Kafka keeps the backlog,
    memory stays bounded (at most queue_size + max_records per partition), and the fetcher keeps polling, so the
    consumer stays in its group (no max.poll.interval timeout) and other partitions keep moving. At half the size
    it `resume()`s.

    Offsets are committed by the workers after the record is handled (every `commit_interval_s`, and when the
    queue runs empty). On rebalance, revoked partitions' workers are cancelled and their done offsets committed;
    cancelling mid-record is safe because processing is idempotent (the record is redelivered and deduplicated).
    """

    def __init__(self, consumer: AIOKafkaConsumer, handler: "MessageHandler", max_records: int = 100,
                 queue_size: int = 50, commit_interval_s: float = 1.0,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 clock: Callable[[], float] = time.monotonic):
        self.consumer = consumer
        self.handler = handler
        self.max_records = max_records
        self.high = max(1, queue_size)
        self.low = self.high // 2
        self.commit_interval_s = commit_interval_s
        self.sleep = sleep
        self.clock = clock
        self.partitions: dict[TopicPartition, _Partition] = {}
        self.max_queued = 0  # high-water mark of any queue, for tests and logs

    # -- fetcher ------------------------------------------------------------------------------------------------

    async def run(self, stop: asyncio.Event, shutdown_grace_s: float = 10.0) -> None:
        try:
            while not stop.is_set():
                batches = await self.consumer.getmany(timeout_ms=500, max_records=self.max_records)
                for tp, records in batches.items():
                    part = self._partition(tp)
                    for record in records:
                        part.queue.put_nowait(record)  # cannot overflow: see the bound in the docstring
                    self.max_queued = max(self.max_queued, part.queue.qsize())
                self._flow_control()
                self._update_gauges()
                self._raise_if_worker_crashed()
        finally:
            await self.close(shutdown_grace_s)

    def _partition(self, tp: TopicPartition) -> _Partition:
        part = self.partitions.get(tp)
        if part is None:
            part = _Partition(tp, asyncio.Queue(maxsize=self.high + self.max_records), last_commit=self.clock())
            part.task = asyncio.create_task(self._work(part), name=f"worker-{tp.topic}-{tp.partition}")
            self.partitions[tp] = part
        return part

    def _flow_control(self) -> None:
        for part in self.partitions.values():
            size = part.queue.qsize()
            if not part.paused and size >= self.high:
                self.consumer.pause(part.tp)
                part.paused = True
                metrics.PAUSES.labels(part.tp.topic).inc()
                log.info("paused %s-%d: %d records queued (downstream slow)", part.tp.topic, part.tp.partition, size)
            elif part.paused and size <= self.low:
                self.consumer.resume(part.tp)
                part.paused = False
                log.info("resumed %s-%d: %d records queued", part.tp.topic, part.tp.partition, size)

    def _update_gauges(self) -> None:
        for part in self.partitions.values():
            labels = (part.tp.topic, str(part.tp.partition))
            metrics.QUEUE_DEPTH.labels(*labels).set(part.queue.qsize())
            metrics.PAUSED.labels(*labels).set(1 if part.paused else 0)
            highwater = getattr(self.consumer, "highwater", lambda tp: None)(part.tp)
            if highwater is not None and part.done_offset is not None:
                metrics.CONSUMER_LAG.labels(*labels).set(max(0, highwater - part.done_offset))

    @staticmethod
    def _forget_gauges(tp: TopicPartition) -> None:
        for gauge in (metrics.QUEUE_DEPTH, metrics.PAUSED, metrics.CONSUMER_LAG):
            try:
                gauge.remove(tp.topic, str(tp.partition))
            except KeyError:
                pass

    def _raise_if_worker_crashed(self) -> None:
        for part in self.partitions.values():
            if part.task is not None and part.task.done() and not part.task.cancelled() and part.task.exception():
                raise RuntimeError(f"worker for {part.tp} crashed") from part.task.exception()

    # -- workers ------------------------------------------------------------------------------------------------

    async def _work(self, part: _Partition) -> None:
        while True:
            record = await part.queue.get()
            if part.rewind_to is not None:
                if record.offset != part.rewind_to:
                    continue  # fetched before the seek; it will come again in order
                part.rewind_to = None
            try:
                await self.handler.handle(record)
            except Exception:
                # Infrastructure is down: don't skip. Drop what is queued, seek back to this record, back off.
                part.failures += 1
                metrics.INFRA_ERRORS.labels(part.tp.topic).inc()
                delay = min(30.0, 0.5 * 2**part.failures) * random.uniform(0.5, 1.0)
                log.exception("infrastructure error at %s offset %d, retry in %.1fs", part.tp, record.offset, delay)
                await self._commit(part)
                while not part.queue.empty():
                    part.queue.get_nowait()
                part.rewind_to = record.offset
                self.consumer.seek(part.tp, record.offset)
                await self.sleep(delay)
                continue
            part.failures = 0
            part.done_offset = record.offset + 1
            if part.queue.empty() or self.clock() - part.last_commit >= self.commit_interval_s:
                await self._commit(part)

    async def _commit(self, part: _Partition) -> None:
        offset = part.done_offset
        if offset is None or offset == part.committed_offset:
            return
        try:
            await self.consumer.commit({part.tp: offset})
        except Exception as exc:  # rebalance or coordinator gone: redelivery is deduplicated, so just log
            log.warning("commit of %s at %d failed: %r", part.tp, offset, exc)
            return
        part.committed_offset = offset
        part.last_commit = self.clock()

    # -- rebalance and shutdown ---------------------------------------------------------------------------------

    async def _stop_partition(self, part: _Partition) -> None:
        if part.task is not None and not part.task.done():
            part.task.cancel()
            try:
                await part.task
            except asyncio.CancelledError:
                pass
            except Exception:
                log.exception("worker for %s failed", part.tp)
        await self._commit(part)

    async def on_partitions_revoked(self, revoked) -> None:
        for tp in revoked:
            part = self.partitions.pop(tp, None)
            if part is not None:
                await self._stop_partition(part)
            self._forget_gauges(tp)
        if revoked:
            log.info("partitions revoked: %s", sorted((tp.topic, tp.partition) for tp in revoked))

    async def on_partitions_assigned(self, assigned) -> None:
        if assigned:
            log.info("partitions assigned: %s", sorted((tp.topic, tp.partition) for tp in assigned))

    async def close(self, grace_s: float = 10.0) -> None:
        """Let workers finish what is queued for up to grace_s, then cancel them and commit what is done."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + grace_s
        while loop.time() < deadline and any(
            not p.queue.empty() and p.rewind_to is None and p.task is not None and not p.task.done()
            for p in self.partitions.values()
        ):
            await asyncio.sleep(0.05)
        for part in list(self.partitions.values()):
            await self._stop_partition(part)
        self.partitions.clear()


async def consume(consumer: AIOKafkaConsumer, handler: "MessageHandler", stop: asyncio.Event, max_records: int,
                  queue_size: int = 50, commit_interval_s: float = 1.0, shutdown_grace_s: float = 10.0
                  ) -> PartitionedConsumer:
    runner = PartitionedConsumer(consumer, handler, max_records, queue_size, commit_interval_s)
    await runner.run(stop, shutdown_grace_s)
    return runner


async def main(settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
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
    # Same processor (same dedup name) for both loops: an event is applied once, whichever loop gets it.
    handler = MessageHandler(
        EventProcessor(pool, settings.consumer_name, erp),
        producer_forward(producer),
        RetryPolicy.from_settings(settings),
        settings.retry_topic,
        settings.dlq_topic,
        sleep=sleep_or_stop,
    )
    main_consumer = new_consumer(settings, settings.consumer_name)
    retry_consumer = new_consumer(settings, f"{settings.consumer_name}-retry")
    runners = []
    for consumer, topic in ((main_consumer, settings.topic), (retry_consumer, settings.retry_topic)):
        runner = PartitionedConsumer(consumer, handler, settings.consumer_max_records,
                                     settings.consumer_queue_size, settings.consumer_commit_interval_s)
        consumer.subscribe([topic], listener=runner)
        runners.append(runner)
    try:
        await start_client(main_consumer)
        await start_client(retry_consumer)
        metrics.serve(settings.metrics_port)
        log.info("consumer %s started (erp=%s, queue=%d/partition)", settings.consumer_name,
                 settings.erp_url or "off", settings.consumer_queue_size)
        await asyncio.gather(*(r.run(stop, settings.consumer_shutdown_grace_s) for r in runners))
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
