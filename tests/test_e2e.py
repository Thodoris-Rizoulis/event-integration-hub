"""End-to-end against the running stack (docker compose): HTTP -> outbox -> relay -> Kafka -> consumer.

Runs only when E2E_BASE_URL is set (the `tests` compose service sets it). Reads the stack's own database via
HUB_DATABASE_URL. Uses fresh ids every run, so it can run repeatedly against the same stack.
"""

import asyncio
import os
from uuid import uuid4

import asyncpg
import httpx
import pytest

from hub.events import make_event_id
from tests.conftest import stripe_event

BASE_URL = os.getenv("E2E_BASE_URL")
pytestmark = [pytest.mark.e2e, pytest.mark.skipif(not BASE_URL, reason="E2E_BASE_URL not set")]


async def wait_for(conn, query, *args, timeout=30.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        row = await conn.fetchrow(query, *args)
        if row is not None or asyncio.get_running_loop().time() > deadline:
            return row
        await asyncio.sleep(0.25)


async def test_duplicate_webhooks_flow_through_and_apply_once():
    customer = f"cus_{uuid4().hex[:10]}"
    body = stripe_event(f"evt_{uuid4().hex[:16]}", customer=customer, email="e2e@example.com")
    event_id = make_event_id("stripe", body["id"])

    async with httpx.AsyncClient(base_url=BASE_URL, timeout=10) as client:
        responses = await asyncio.gather(*(client.post("/webhooks/stripe", json=body) for _ in range(5)))
    assert sorted(r.status_code for r in responses) == [200, 200, 200, 200, 202]

    conn = await asyncpg.connect(os.environ["HUB_DATABASE_URL"])
    try:
        row = await wait_for(
            conn, "SELECT applied_events, last_event_id FROM entity_state WHERE subject = $1", f"customer:{customer}"
        )
        assert row is not None, "event never reached the consumer"
        await asyncio.sleep(2)  # give any (wrong) second application time to show up
        row = await conn.fetchrow("SELECT applied_events, last_event_id FROM entity_state WHERE subject = $1",
                                  f"customer:{customer}")
        assert row["applied_events"] == 1
        assert row["last_event_id"] == event_id
        assert await conn.fetchval("SELECT published_at IS NOT NULL FROM outbox WHERE event_id = $1", event_id)
        assert await conn.fetchval("SELECT count(*) FROM processed_events WHERE event_id = $1", event_id) == 1
    finally:
        await conn.close()


async def test_many_events_none_lost():
    run = uuid4().hex[:8]
    bodies = [stripe_event(f"evt_{run}_{i}", customer=f"cus_{run}_{i}") for i in range(50)]
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=10) as client:
        responses = await asyncio.gather(*(client.post("/webhooks/stripe", json=b) for b in bodies))
    assert all(r.status_code == 202 for r in responses)

    conn = await asyncpg.connect(os.environ["HUB_DATABASE_URL"])
    try:
        query = "SELECT count(*) AS n, sum(applied_events) AS total FROM entity_state WHERE subject LIKE $1"
        pattern = f"customer:cus_{run}_%"
        deadline = asyncio.get_running_loop().time() + 30
        while True:
            row = await conn.fetchrow(query, pattern)
            if row["n"] == 50 or asyncio.get_running_loop().time() > deadline:
                break
            await asyncio.sleep(0.25)
        assert row["n"] == 50
        assert row["total"] == 50
    finally:
        await conn.close()
