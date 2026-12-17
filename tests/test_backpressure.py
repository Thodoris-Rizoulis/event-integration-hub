"""Backpressure: outbox lag drives 503 at the ingest; the relay batch adapts to the lag."""

import httpx
import pytest

from hub.backpressure import Limits, OutboxMonitor
from hub.ingest import create_app
from hub.outbox import record_webhook
from hub.relay import AdaptiveBatch, Relay
from tests.conftest import make_event, stripe_event


async def backlog(pool, n: int, prefix: str = "b") -> None:
    for i in range(n):
        await record_webhook(pool, make_event(key=f"{prefix}{i}", subject=f"customer:{prefix}{i}"), {}, {}, {})


async def test_monitor_reads_backlog_and_age_and_caches(pool):
    now = [0.0]
    monitor = OutboxMonitor(pool, Limits(max_backlog=3, max_age_s=60, refresh_s=1.0), clock=lambda: now[0])
    assert (await monitor.lag()).backlog == 0
    await backlog(pool, 5)
    assert (await monitor.lag()).backlog == 0  # cached reading
    now[0] = 2.0
    lag = await monitor.lag()
    assert lag.backlog == 4  # counted only up to the limit + 1: cheap even with a huge backlog
    assert lag.oldest_age_s >= 0
    assert await monitor.overloaded() == lag


async def test_monitor_flags_old_unpublished_rows(pool):
    await backlog(pool, 1)
    async with pool.acquire() as conn:
        await conn.execute("UPDATE outbox SET created_at = now() - interval '2 minutes'")
    lag = await OutboxMonitor(pool, Limits(max_backlog=100, max_age_s=30, refresh_s=0)).overloaded()
    assert lag is not None and lag.oldest_age_s > 100


@pytest.fixture
async def limited_client(pool, test_dsn):
    app = create_app(test_dsn, limits=Limits(max_backlog=2, max_age_s=999, refresh_s=0), retry_after_s=7)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
            yield c


async def test_ingest_sheds_load_with_503_when_outbox_lags(limited_client, pool):
    assert (await limited_client.post("/webhooks/stripe", json=stripe_event("evt_1"))).status_code == 202
    await backlog(pool, 2)  # now 3 unpublished > 2
    resp = await limited_client.post("/webhooks/stripe", json=stripe_event("evt_2"))
    assert resp.status_code == 503
    assert resp.headers["retry-after"] == "7"
    assert resp.json()["error"] == "backpressure"
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM inbound_webhooks WHERE idempotency_key = 'evt_2'") == 0

    async with pool.acquire() as conn:  # relay catches up
        await conn.execute("UPDATE outbox SET published_at = now()")
    assert (await limited_client.post("/webhooks/stripe", json=stripe_event("evt_2"))).status_code == 202  # the retry


def test_adaptive_batch_grows_when_full_and_shrinks_when_drained_or_slow():
    b = AdaptiveBatch(10, 100, target_s=1.0)
    assert [b.update(b.size, 0.1) for _ in range(5)] == [20, 40, 80, 100, 100]  # full batches: double up to max
    assert b.update(30, 0.1) == 50  # backlog drained: halve
    assert b.update(50, 5.0) == 25  # full but slow: halve
    assert [b.update(0, 0.0) for _ in range(3)] == [12, 10, 10]  # idle: back to min
    with pytest.raises(ValueError):
        AdaptiveBatch(0, 10)


async def test_relay_batches_grow_with_the_backlog(pool):
    await backlog(pool, 150)
    sizes = []

    async def publish(rows):
        sizes.append(len(rows))

    relay = Relay(pool, publish, AdaptiveBatch(10, 64))
    while await relay.run_once():
        pass
    assert sizes == [10, 20, 40, 64, 16]  # sum 150; grows while full, capped at max
    assert relay.batch_size < 64  # and shrinks again once drained
