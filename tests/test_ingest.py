"""Ingest: raw webhook + outbox row in one transaction; duplicates (sequential and concurrent) are stored once."""

import asyncio

import httpx
import pytest

from hub.ingest import create_app
from tests.conftest import stripe_event


@pytest.fixture
async def client(pool, test_dsn):
    app = create_app(test_dsn)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


async def counts(pool) -> tuple[int, int]:
    async with pool.acquire() as conn:
        return (
            await conn.fetchval("SELECT count(*) FROM inbound_webhooks"),
            await conn.fetchval("SELECT count(*) FROM outbox"),
        )


async def test_new_webhook_accepted_and_stored(client, pool):
    resp = await client.post("/webhooks/stripe", json=stripe_event("evt_a"))
    assert resp.status_code == 202
    assert resp.json()["duplicate"] is False
    assert await counts(pool) == (1, 1)
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT kafka_key, payload, published_at FROM outbox")
    assert row["kafka_key"] == "stripe|customer:cus_1"
    assert row["payload"]["idempotency_key"] == "evt_a"
    assert row["published_at"] is None


async def test_duplicate_webhook_stored_once(client, pool):
    body = stripe_event("evt_dup")
    first = await client.post("/webhooks/stripe", json=body)
    second = await client.post("/webhooks/stripe", json=body)
    assert first.status_code == 202
    assert second.status_code == 200
    assert second.json() == {"event_id": first.json()["event_id"], "duplicate": True}
    assert await counts(pool) == (1, 1)


async def test_concurrent_duplicates_stored_once(client, pool):
    body = stripe_event("evt_race")
    responses = await asyncio.gather(*(client.post("/webhooks/stripe", json=body) for _ in range(20)))
    codes = sorted(r.status_code for r in responses)
    assert codes.count(202) == 1
    assert codes.count(200) == 19
    assert len({r.json()["event_id"] for r in responses}) == 1
    assert await counts(pool) == (1, 1)


async def test_distinct_events_all_stored(client, pool):
    await asyncio.gather(*(client.post("/webhooks/stripe", json=stripe_event()) for _ in range(10)))
    assert await counts(pool) == (10, 10)


async def test_generic_source_with_idempotency_key(client, pool):
    body = {"type": "order.paid", "subject": "order:1", "data": {"total": 10}}
    r1 = await client.post("/webhooks/generic", json=body, headers={"Idempotency-Key": "abc"})
    r2 = await client.post("/webhooks/generic", json=body, headers={"Idempotency-Key": "abc"})
    assert (r1.status_code, r2.status_code) == (202, 200)
    assert await counts(pool) == (1, 1)


async def test_auth_headers_not_stored(client, pool):
    await client.post("/webhooks/stripe", json=stripe_event(), headers={"Authorization": "Bearer secret"})
    async with pool.acquire() as conn:
        headers = await conn.fetchval("SELECT headers FROM inbound_webhooks")
    assert "authorization" not in headers


@pytest.mark.parametrize(
    "path,kwargs,status",
    [
        ("/webhooks/unknown", {"json": {"id": "x"}}, 404),
        ("/webhooks/stripe", {"content": b"not json", "headers": {"content-type": "application/json"}}, 400),
        ("/webhooks/stripe", {"json": [1, 2]}, 400),
        ("/webhooks/stripe", {"json": {"type": "x"}}, 422),
    ],
)
async def test_bad_requests_rejected_and_nothing_stored(client, pool, path, kwargs, status):
    resp = await client.post(path, **kwargs)
    assert resp.status_code == status
    assert await counts(pool) == (0, 0)
