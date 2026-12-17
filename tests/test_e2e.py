"""End-to-end against the running stack (docker compose): HTTP -> outbox -> relay -> Kafka -> consumer.

Runs only when E2E_BASE_URL is set (the `tests` compose service sets it). Reads the stack's own database via
HUB_DATABASE_URL. Uses fresh ids every run, so it can run repeatedly against the same stack.
"""

import asyncio
import json
import os
from uuid import uuid4

import asyncpg
import httpx
import pytest

from hub.config import Settings
from hub.consumer import producer_forward
from hub.dlq import read_all, replay, select
from hub.events import make_event_id
from hub.kafka import start_producer
from hub.send import send
from tests.conftest import stripe_event

BASE_URL = os.getenv("E2E_BASE_URL")
ERP_URL = os.getenv("E2E_ERP_URL", "http://localhost:8080")
pytestmark = [pytest.mark.e2e, pytest.mark.skipif(not BASE_URL, reason="E2E_BASE_URL not set")]


async def post_stripe(body: dict, times: int = 1) -> list[httpx.Response]:
    """Signed like Stripe would, with the secret the ingest uses."""
    raw = json.dumps(body).encode()
    return await send(BASE_URL, "stripe", raw, os.environ.get("HUB_STRIPE_WEBHOOK_SECRET", ""), times)


async def erp_applies(event_id) -> int:
    async with httpx.AsyncClient(base_url=ERP_URL) as c:
        return (await c.get(f"/admin/applies/{event_id}")).json()["applies"]


async def set_erp_fault(customer: str, status: int | None, times: int | None = None) -> None:
    async with httpx.AsyncClient(base_url=ERP_URL) as c:
        if status is None:
            await c.delete(f"/admin/faults/customers/{customer}")
        else:
            await c.put(f"/admin/faults/customers/{customer}", json={"status": status, "times": times})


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

    responses = await post_stripe(body, times=5)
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
        assert await erp_applies(event_id) == 1  # downstream also applied exactly once
    finally:
        await conn.close()


async def test_many_events_none_lost():
    run = uuid4().hex[:8]
    bodies = [stripe_event(f"evt_{run}_{i}", customer=f"cus_{run}_{i}") for i in range(50)]
    responses = [r for b in bodies for r in await post_stripe(b)]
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


async def test_unsigned_webhook_rejected():
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        resp = await client.post("/webhooks/stripe", json=stripe_event())
    assert resp.status_code == 401


async def test_transient_erp_failures_are_retried_and_applied_once():
    customer = f"cus_{uuid4().hex[:10]}"
    await set_erp_fault(customer, 503, times=4)  # more than the in-place attempts: needs the retry topic
    body = stripe_event(f"evt_{uuid4().hex[:16]}", customer=customer)
    event_id = make_event_id("stripe", body["id"])
    assert (await post_stripe(body))[0].status_code == 202

    conn = await asyncpg.connect(os.environ["HUB_DATABASE_URL"])
    try:
        row = await wait_for(conn, "SELECT applied_events FROM entity_state WHERE subject = $1",
                             f"customer:{customer}", timeout=40)
        assert row is not None and row["applied_events"] == 1
        assert await erp_applies(event_id) == 1
    finally:
        await conn.close()


async def test_poison_downstream_goes_to_dlq_and_replay_applies_once():
    customer = f"cus_{uuid4().hex[:10]}"
    await set_erp_fault(customer, 503)  # ERP down for this customer, forever
    body = stripe_event(f"evt_{uuid4().hex[:16]}", customer=customer)
    event_id = str(make_event_id("stripe", body["id"]))
    assert (await post_stripe(body))[0].status_code == 202
    settings = Settings()
    # While it is being retried, other traffic (same topic, maybe same partition) keeps flowing.
    other = stripe_event(f"evt_{uuid4().hex[:16]}", customer=f"cus_{uuid4().hex[:10]}")
    assert (await post_stripe(other))[0].status_code == 202
    conn = await asyncpg.connect(os.environ["HUB_DATABASE_URL"])
    try:
        assert await wait_for(conn, "SELECT 1 FROM entity_state WHERE subject = $1",
                              f"customer:{other['data']['object']['id']}", timeout=10) is not None
    finally:
        await conn.close()

    # Retries are exhausted -> dead letter.
    deadline = asyncio.get_running_loop().time() + 60
    while True:
        letters = select(await read_all(settings), event_ids=[event_id])
        if letters or asyncio.get_running_loop().time() > deadline:
            break
        await asyncio.sleep(1)
    assert letters, "event never reached the DLQ"
    assert letters[-1].headers["x-attempt"] == str(settings.retry_max_redeliveries)

    conn = await asyncpg.connect(os.environ["HUB_DATABASE_URL"])
    try:
        assert await conn.fetchrow("SELECT 1 FROM entity_state WHERE subject = $1", f"customer:{customer}") is None

        # Fix the downstream, replay twice (operator error): applied exactly once.
        await set_erp_fault(customer, None)
        producer = await start_producer(settings)
        try:
            await replay(letters[-1:], producer_forward(producer), settings.topic)
            await replay(letters[-1:], producer_forward(producer), settings.topic)
        finally:
            await producer.stop()
        row = await wait_for(conn, "SELECT applied_events FROM entity_state WHERE subject = $1",
                             f"customer:{customer}")
        assert row is not None
        await asyncio.sleep(2)
        assert await conn.fetchval("SELECT applied_events FROM entity_state WHERE subject = $1",
                                   f"customer:{customer}") == 1
        assert await erp_applies(event_id) == 1
    finally:
        await conn.close()
