"""Idempotent consumer: duplicate Kafka deliveries are applied exactly once."""

import asyncio
from datetime import UTC, datetime

import pytest
from aiokafka import TopicPartition

from hub.consumer import EventProcessor, MessageHandler, PartitionedConsumer, RetryPolicy, consume
from tests.conftest import ForwardRecorder, Record, SleepRecorder, encoded, make_event


async def state(pool, subject="customer:c1"):
    async with pool.acquire() as conn:
        return await conn.fetchrow("SELECT * FROM entity_state WHERE subject = $1", subject)


async def processed_count(pool) -> int:
    async with pool.acquire() as conn:
        return await conn.fetchval("SELECT count(*) FROM processed_events")


async def test_same_event_twice_applied_once(pool):
    p = EventProcessor(pool, "entity-sync")
    ev = make_event()
    assert await p.process(ev) is True
    assert await p.process(ev) is False
    row = await state(pool)
    assert row["applied_events"] == 1
    assert await processed_count(pool) == 1


async def test_concurrent_duplicates_applied_once(pool):
    p = EventProcessor(pool, "entity-sync")
    ev = make_event()
    results = await asyncio.gather(*(p.process(ev) for _ in range(10)))
    assert results.count(True) == 1
    assert (await state(pool))["applied_events"] == 1


async def test_distinct_events_all_applied(pool):
    p = EventProcessor(pool, "entity-sync")
    for i in range(5):
        await p.process(make_event(key=f"k{i}", occurred=datetime(2026, 12, 1, 0, i, tzinfo=UTC), data={"n": i}))
    row = await state(pool)
    assert row["applied_events"] == 5
    assert row["data"] == {"n": 4}


async def test_out_of_order_event_does_not_overwrite_newer_state(pool):
    p = EventProcessor(pool, "entity-sync")
    await p.process(make_event(key="new", occurred=datetime(2026, 12, 2, tzinfo=UTC), data={"v": "new"}))
    await p.process(make_event(key="old", occurred=datetime(2026, 12, 1, tzinfo=UTC), data={"v": "old"}))
    row = await state(pool)
    assert row["data"] == {"v": "new"}
    assert row["applied_events"] == 2


async def test_each_consumer_group_has_its_own_dedup(pool):
    ev = make_event()
    assert await EventProcessor(pool, "a").process(ev) is True
    assert await EventProcessor(pool, "b").process(ev) is True
    assert await EventProcessor(pool, "a").process(ev) is False


async def test_failure_inside_transaction_leaves_no_dedup_row(pool):
    """If the side effect fails, the dedup row must roll back too, or the event would be lost on retry."""

    class Broken(EventProcessor):
        async def _apply(self, conn, event):
            raise RuntimeError("downstream down")

    ev = make_event()
    try:
        await Broken(pool, "entity-sync").process(ev)
    except RuntimeError:
        pass
    assert await processed_count(pool) == 0
    assert await EventProcessor(pool, "entity-sync").process(ev) is True


# --- Kafka loop with a fake consumer -------------------------------------------------------------------------


class FakeConsumer:
    """In-memory partition logs with aiokafka's getmany/commit/seek/pause/resume semantics.

    Sets `stop` once every record of every partition is committed (or after `max_polls` polls)."""

    def __init__(self, log: list[bytes] | dict[int, list[bytes]], stop: asyncio.Event, max_polls: int = 2000):
        logs = log if isinstance(log, dict) else {0: log}
        self.logs = {TopicPartition("events.v1", p): records for p, records in logs.items()}
        self.position = {tp: 0 for tp in self.logs}
        self.commits: dict[TopicPartition, int] = {}
        self.paused_tps: set[TopicPartition] = set()
        self.pause_calls: list[TopicPartition] = []
        self.resume_calls: list[TopicPartition] = []
        self.stop = stop
        self.polls = 0
        self.max_polls = max_polls
        self.tp = TopicPartition("events.v1", 0)

    @property
    def committed(self) -> int | None:
        return self.commits.get(self.tp)

    async def getmany(self, timeout_ms: int, max_records: int):
        self.polls += 1
        if all(self.commits.get(tp) == len(r) for tp, r in self.logs.items()) or self.polls > self.max_polls:
            self.stop.set()
            return {}
        out = {}
        active = [tp for tp in self.logs if tp not in self.paused_tps]
        share = max(1, max_records // max(1, len(active)))  # fair split, like the broker's per-partition fetch
        for tp in active:
            pos = self.position[tp]
            batch = [Record(v, o, partition=tp.partition) for o, v in enumerate(self.logs[tp])][pos : pos + share]
            if batch:
                out[tp] = batch
                self.position[tp] += len(batch)
        await asyncio.sleep(0.001 if out else 0.005)
        return out

    async def commit(self, offsets):
        self.commits.update(offsets)

    def seek(self, tp, offset):
        self.position[tp] = offset

    def pause(self, *tps):
        self.paused_tps.update(tps)
        self.pause_calls.extend(tps)

    def resume(self, *tps):
        self.paused_tps.difference_update(tps)
        self.resume_calls.extend(tps)


def handler_for(processor, forward=None) -> MessageHandler:
    return MessageHandler(processor, forward or ForwardRecorder(), RetryPolicy(), "events.v1.retry",
                          "events.v1.dlq", sleep=SleepRecorder())


@pytest.fixture
def no_jitter(monkeypatch):
    monkeypatch.setattr("hub.consumer.random.uniform", lambda a, b: 0.0)


async def test_redelivered_batch_after_crash_is_not_applied_twice(pool):
    """Crash after the DB commit but before the offset commit: Kafka redelivers the whole batch."""
    handler = handler_for(EventProcessor(pool, "entity-sync"))
    events = [make_event(key=f"k{i}", subject=f"customer:c{i}") for i in range(3)]
    for ev in events:  # first run: processed, then "crash" (offsets never committed)
        assert await handler.handle(Record(encoded(ev))) == "applied"
    stop = asyncio.Event()
    fake = FakeConsumer([encoded(ev) for ev in events], stop)
    await consume(fake, handler, stop, max_records=10)  # redelivery
    assert fake.committed == 3
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT sum(applied_events) FROM entity_state") == 3


async def test_duplicates_and_poison_in_stream(pool):
    ev = make_event()
    forward = ForwardRecorder()
    stop = asyncio.Event()
    fake = FakeConsumer([encoded(ev)] * 5 + [b"{not json"], stop)
    await consume(fake, handler_for(EventProcessor(pool, "entity-sync"), forward), stop, max_records=2)
    assert fake.committed == 6  # the poison message no longer blocks the partition...
    assert [t for t, *_ in forward.sent] == ["events.v1.dlq"]  # ...and is kept in the DLQ, not dropped
    assert (await state(pool))["applied_events"] == 1


async def test_transient_failure_is_retried_in_place(pool, no_jitter):
    calls = {"n": 0}

    class FlakyOnce(EventProcessor):
        async def _apply(self, conn, event):
            calls["n"] += 1
            if calls["n"] == 2:
                raise RuntimeError("transient")
            await super()._apply(conn, event)

    events = [make_event(key=f"k{i}", subject=f"customer:c{i}") for i in range(3)]
    forward = ForwardRecorder()
    stop = asyncio.Event()
    fake = FakeConsumer([encoded(ev) for ev in events], stop)
    await consume(fake, handler_for(FlakyOnce(pool, "entity-sync"), forward), stop, max_records=10)
    assert fake.committed == 3
    assert forward.sent == []
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT subject, applied_events FROM entity_state ORDER BY subject")
    assert [(r["subject"], r["applied_events"]) for r in rows] == [
        ("customer:c0", 1),
        ("customer:c1", 1),
        ("customer:c2", 1),
    ]


async def test_infrastructure_error_rewinds_without_skipping(pool, no_jitter):
    calls = {"n": 0}

    class DbBlip(EventProcessor):
        async def process(self, event):
            calls["n"] += 1
            if calls["n"] == 2:
                raise ConnectionRefusedError("postgres down")
            return await super().process(event)

    events = [make_event(key=f"k{i}", subject=f"customer:c{i}") for i in range(3)]
    forward = ForwardRecorder()
    stop = asyncio.Event()
    fake = FakeConsumer([encoded(ev) for ev in events], stop)
    await consume(fake, handler_for(DbBlip(pool, "entity-sync"), forward), stop, max_records=10)
    assert fake.committed == 3
    assert forward.sent == []  # infra errors don't burn the message's retries
    assert calls["n"] == 4  # k1 tried twice
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT sum(applied_events) FROM entity_state") == 3


# --- Backpressure: bounded per-partition queues, pause()/resume() ------------------------------------------------


async def test_slow_partition_is_paused_then_resumed_and_nothing_is_lost(pool):
    """Partition 0's downstream is stuck until partition 1 is completely done: partition 1 must not be held back,
    partition 0's queue fills and it is paused (Kafka keeps the backlog); when the downstream recovers it drains,
    is resumed, and every event is applied exactly once. (A gate instead of timing: Windows timers are coarse.)"""
    fast_done = asyncio.Event()
    fast_applied = 0

    class StuckForSome(EventProcessor):
        async def _apply(self, conn, event):
            nonlocal fast_applied
            if "slow" in event.subject:
                await fast_done.wait()  # the downstream for partition 0 is "slow" until partition 1 has finished
            await super()._apply(conn, event)
            if "fast" in event.subject:
                fast_applied += 1
                if fast_applied == 40:
                    fast_done.set()

    slow = [make_event(key=f"s{i}", subject=f"customer:slow{i}") for i in range(40)]
    fast = [make_event(key=f"f{i}", subject=f"customer:fast{i}") for i in range(40)]
    stop = asyncio.Event()
    fake = FakeConsumer({0: [encoded(e) for e in slow], 1: [encoded(e) for e in fast]}, stop)
    runner = PartitionedConsumer(fake, handler_for(StuckForSome(pool, "entity-sync")), max_records=10, queue_size=6)
    await asyncio.wait_for(runner.run(stop), 20)  # would time out if partition 1 were blocked by partition 0

    p0 = TopicPartition("events.v1", 0)
    assert p0 in fake.pause_calls and p0 in fake.resume_calls
    assert runner.max_queued <= 6 + 10  # bounded: queue_size + one fetch
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM entity_state") == 80
        assert await conn.fetchval("SELECT max(applied_events) FROM entity_state") == 1


class RecordingHandler:
    def __init__(self, delay: float = 0.01):
        self.delay = delay
        self.seen: list[tuple[int, int]] = []
        self.in_flight = 0
        self.max_in_flight = 0

    async def handle(self, record):
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        await asyncio.sleep(self.delay)
        self.seen.append((record.partition, record.offset))
        self.in_flight -= 1
        return "applied"


async def test_partitions_run_in_parallel_and_keep_their_order():
    stop = asyncio.Event()
    fake = FakeConsumer({p: [b"x"] * 10 for p in range(3)}, stop)
    handler = RecordingHandler()
    await asyncio.wait_for(consume(fake, handler, stop, max_records=5, queue_size=4), 10)
    assert handler.max_in_flight == 3  # one worker per partition
    for p in range(3):
        assert [o for part, o in handler.seen if part == p] == list(range(10))
    assert all(fake.commits[tp] == 10 for tp in fake.logs)


async def test_revoked_partition_worker_is_cancelled_and_done_offset_committed():
    """Rebalance mid-record: the worker is cancelled (safe, processing is idempotent) and what was done is committed."""
    gate = asyncio.Event()

    class BlockOnSecond(RecordingHandler):
        async def handle(self, record):
            if record.offset == 1:
                await gate.wait()  # never set: stuck downstream
            return await super().handle(record)

    stop = asyncio.Event()
    fake = FakeConsumer([b"x"] * 3, stop)
    runner = PartitionedConsumer(fake, BlockOnSecond(delay=0), max_records=10, queue_size=10)
    task = asyncio.create_task(runner.run(stop))
    for _ in range(200):
        if fake.committed == 1:
            break
        await asyncio.sleep(0.005)
    tp = TopicPartition("events.v1", 0)
    worker = runner.partitions[tp].task
    await runner.on_partitions_revoked({tp})
    assert worker.cancelled()
    assert fake.commits[tp] == 1 and tp not in runner.partitions
    stop.set()
    await asyncio.wait_for(task, 5)
