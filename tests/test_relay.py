"""Outbox relay: at-least-once publishing; crashes cause re-publishing, which the consumer absorbs."""

import asyncio

import pytest

from hub.consumer import EventProcessor
from hub.events import Event
from hub.outbox import record_webhook
from hub.relay import OutboxRow, Relay
from tests.conftest import make_event


async def seed(pool, n: int) -> list[Event]:
    events = [make_event(key=f"k{i}", subject=f"customer:c{i}") for i in range(n)]
    for ev in events:
        await record_webhook(pool, ev, {}, {"raw": True}, {})
    return events


async def unpublished(pool) -> int:
    async with pool.acquire() as conn:
        return await conn.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL")


class Recorder:
    def __init__(self, fail: bool = False, delay: float = 0.0):
        self.sent: list[OutboxRow] = []
        self.fail = fail
        self.delay = delay

    async def __call__(self, rows: list[OutboxRow]) -> None:
        await asyncio.sleep(self.delay)
        self.sent.extend(rows)
        if self.fail:
            raise ConnectionError("broker unavailable after send")


async def test_publishes_in_order_and_marks_published(pool):
    events = await seed(pool, 5)
    rec = Recorder()
    relay = Relay(pool, rec, batch_size=2)
    assert [await relay.run_once() for _ in range(4)] == [2, 2, 1, 0]
    assert [r.event_id for r in rec.sent] == [e.event_id for e in events]
    assert await unpublished(pool) == 0


async def test_publish_failure_keeps_rows_and_counts_attempts(pool):
    await seed(pool, 3)
    with pytest.raises(ConnectionError):
        await Relay(pool, Recorder(fail=True)).run_once()
    assert await unpublished(pool) == 3
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT min(publish_attempts) FROM outbox") == 1


async def test_crash_after_send_republishes_and_consumer_applies_once(pool):
    """Messages reached Kafka, but the relay died before marking them: they are sent again."""
    await seed(pool, 3)
    flaky = Recorder(fail=True)
    with pytest.raises(ConnectionError):
        await Relay(pool, flaky).run_once()
    ok = Recorder()
    assert await Relay(pool, ok).run_once() == 3

    delivered = flaky.sent + ok.sent  # what the broker saw: every event twice
    assert len(delivered) == 6
    processor = EventProcessor(pool, "entity-sync")
    results = [await processor.process(Event.model_validate(r.payload)) for r in delivered]
    assert results.count(True) == 3
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT sum(applied_events) FROM entity_state") == 3


async def test_parallel_relays_never_take_the_same_rows(pool):
    await seed(pool, 50)
    rec_a, rec_b = Recorder(delay=0.05), Recorder(delay=0.05)
    a, b = Relay(pool, rec_a, batch_size=10), Relay(pool, rec_b, batch_size=10)

    async def drain(relay):
        while await relay.run_once():
            pass

    await asyncio.gather(drain(a), drain(b))
    ids = [r.event_id for r in rec_a.sent + rec_b.sent]
    assert len(ids) == 50 == len(set(ids))
    assert rec_a.sent and rec_b.sent  # both did work
    assert await unpublished(pool) == 0


async def test_run_loop_stops_cleanly(pool):
    await seed(pool, 3)
    stop = asyncio.Event()
    rec = Recorder()
    task = asyncio.create_task(Relay(pool, rec).run(stop, poll_interval=0.01))
    for _ in range(100):
        if len(rec.sent) == 3:
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, 2)
    assert len(rec.sent) == 3
