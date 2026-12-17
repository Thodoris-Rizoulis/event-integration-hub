"""Idempotent consumer: duplicate Kafka deliveries are applied exactly once."""

import asyncio
from datetime import UTC, datetime

import pytest
from aiokafka import TopicPartition

from hub.consumer import EventProcessor, MessageHandler, RetryPolicy, consume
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
    """Serves records from an in-memory partition log; commit/seek behave like aiokafka."""

    def __init__(self, log: list[bytes], stop: asyncio.Event):
        self.log = log
        self.position = 0
        self.committed: int | None = None
        self.stop = stop
        self.tp = TopicPartition("events.v1", 0)

    async def getmany(self, timeout_ms: int, max_records: int):
        if self.position >= len(self.log):
            self.stop.set()
            return {}
        batch = [Record(v, o) for o, v in enumerate(self.log)][self.position : self.position + max_records]
        self.position += len(batch)
        return {self.tp: batch}

    async def commit(self, offsets):
        self.committed = offsets[self.tp]

    def seek(self, tp, offset):
        self.position = offset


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
