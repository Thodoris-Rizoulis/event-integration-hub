"""End-to-end against the running stack (docker compose): HTTP -> outbox -> relay -> Kafka -> consumer.

Runs only when E2E_BASE_URL is set (the `tests` compose service sets it). Reads the stack's own database via
HUB_DATABASE_URL. Uses fresh ids every run, so it can run repeatedly against the same stack.
"""

import asyncio
import time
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
from hub.lag import consumer_lag
from hub.send import send
from tests.conftest import stripe_event

BASE_URL = os.getenv("E2E_BASE_URL")
ERP_URL = os.getenv("E2E_ERP_URL", "http://localhost:8080")
GMAIL_URL = os.getenv("E2E_GMAIL_URL", "http://localhost:8081")
pytestmark = [pytest.mark.e2e, pytest.mark.skipif(not BASE_URL, reason="E2E_BASE_URL not set")]


async def post_stripe(body: dict, times: int = 1) -> list[httpx.Response]:
    """Signed like Stripe would, with the secret the ingest uses."""
    raw = json.dumps(body).encode()
    return await send(BASE_URL, "stripe", raw, os.environ.get("HUB_STRIPE_WEBHOOK_SECRET", ""), times,
                      retries_on_503=5)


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


async def test_slow_downstream_builds_lag_then_catches_up_with_nothing_lost():
    """M3 demo as a test: the ERP gets slow, consumer lag grows (partitions pause instead of buffering without
    bound), nothing is dropped, and everything is applied exactly once after the ERP recovers."""
    run = uuid4().hex[:8]
    n = 180
    settings = Settings()
    async with httpx.AsyncClient(base_url=ERP_URL) as erp:
        before = (await erp.get("/admin/stats")).json()["faults"]
        await erp.post("/admin/faults", json={**before, "latency_ms": 100})
        try:
            bodies = [stripe_event(f"evt_{run}_{i}", customer=f"cus_{run}_{i}") for i in range(n)]
            sem = asyncio.Semaphore(20)

            async def post(body):
                async with sem:
                    return (await post_stripe(body))[0].status_code

            assert set(await asyncio.gather(*(post(b) for b in bodies))) == {202}
            peak = 0
            for _ in range(40):  # up to ~10 s: watch the lag build up
                peak = max(peak, sum((await consumer_lag(settings, settings.consumer_name, settings.topic)).values()))
                if peak >= 30:
                    break
                await asyncio.sleep(0.25)
            assert peak >= 30, f"consumer lag never built up (peak {peak})"
        finally:
            await erp.post("/admin/faults", json=before)  # downstream recovers

    conn = await asyncpg.connect(os.environ["HUB_DATABASE_URL"])
    try:
        query = "SELECT count(*) AS n, sum(applied_events) AS total FROM entity_state WHERE subject LIKE $1"
        deadline = asyncio.get_running_loop().time() + 60
        while True:
            row = await conn.fetchrow(query, f"customer:cus_{run}_%")
            if row["n"] == n or asyncio.get_running_loop().time() > deadline:
                break
            await asyncio.sleep(0.5)
        assert row["n"] == n and row["total"] == n  # none lost, none applied twice
    finally:
        await conn.close()
    for i in (0, n // 2, n - 1):
        assert await erp_applies(make_event_id("stripe", f"evt_{run}_{i}")) == 1


async def test_gmail_and_erp_pollers_feed_the_pipeline():
    async with httpx.AsyncClient(base_url=GMAIL_URL) as gmail:
        msg = (await gmail.post("/admin/messages", json={"sender": "e2e@example.com", "subject": "poll me"})).json()
    thread = msg["messages"][0]["threadId"]
    async with httpx.AsyncClient(base_url=ERP_URL) as erp:
        order = (await erp.post("/admin/orders", json={"total": 42.5})).json()["orders"][0]
        await erp.post("/admin/orders", json={"id": order["id"], "status": "paid", "total": 42.5})

    conn = await asyncpg.connect(os.environ["HUB_DATABASE_URL"])
    try:
        mail = await wait_for(conn, "SELECT data FROM entity_state WHERE source = 'gmail' AND subject = $1",
                              f"thread:{thread}", timeout=30)
        assert mail is not None and json.loads(mail["data"])["subject"] == "poll me"  # plain connection: jsonb is text
        row = await wait_for(conn, "SELECT last_type, data, applied_events FROM entity_state "
                                   "WHERE source = 'erp' AND subject = $1 AND data->>'status' = 'paid'",
                             f"order:{order['id']}", timeout=30)
        assert row is not None, "the paid order never arrived"
        assert row["last_type"] == "order.updated"
        # A poller sees state, not a change log: if both versions changed between two polls, only v2 is seen.
        assert row["applied_events"] in (1, 2)
        checkpoints = {r["name"] for r in await conn.fetch("SELECT name FROM poller_checkpoints")}
        assert {"gmail:me", "erp:orders"} <= checkpoints
    finally:
        await conn.close()


PROMETHEUS_URL = os.getenv("E2E_PROMETHEUS_URL", "http://localhost:9090")


async def prom_query(client: httpx.AsyncClient, query: str) -> float:
    result = (await client.get("/api/v1/query", params={"query": query})).json()["data"]["result"]
    return float(result[0]["value"][1]) if result else 0.0


async def test_prometheus_scrapes_every_service_counts_events_and_links_traces():
    async with httpx.AsyncClient(base_url=PROMETHEUS_URL) as prom:
        targets = (await prom.get("/api/v1/targets")).json()["data"]["activeTargets"]
        assert {t["labels"]["job"]: t["health"] for t in targets} == {
            job: "up" for job in ("ingest", "relay", "consumer", "pollers", "otel-collector")}
        rules = {r["name"] for g in (await prom.get("/api/v1/rules")).json()["data"]["groups"] for r in g["rules"]}
        assert {"HubServiceDown", "OutboxLagging", "DeadLetters", "PollerStale"} <= rules

        before = await prom_query(prom, 'sum(hub_consumer_events_total{outcome="applied"})')
        run = uuid4().hex[:8]
        for i in range(5):
            assert (await post_stripe(stripe_event(f"evt_{run}_{i}", customer=f"cus_{run}_{i}")))[0].status_code == 202
        deadline = asyncio.get_running_loop().time() + 30
        while await prom_query(prom, 'sum(hub_consumer_events_total{outcome="applied"})') < before + 5:
            assert asyncio.get_running_loop().time() < deadline, "applied counter never moved"
            await asyncio.sleep(1)

        # Exemplars: latency samples carry the trace id, which is how Grafana jumps to Jaeger.
        resp = await prom.get("/api/v1/query_exemplars", params={
            "query": "hub_end_to_end_seconds_bucket", "start": str(int(time.time()) - 300), "end": str(int(time.time()))})
        exemplars = [e for series in resp.json()["data"] for e in series["exemplars"]]
        assert exemplars and all(len(e["labels"]["trace_id"]) == 32 for e in exemplars)
