"""Stripe CLI compatibility: real-shaped test-mode events, signed the way `stripe listen` signs them
(`Stripe-Signature: t=..,v1=..,v0=..`), go through the same verification and normalization.

The live path (`stripe listen --forward-to ...` + `stripe trigger ...`) needs a Stripe test-mode key; see README."""

import json
import time
from pathlib import Path

import httpx
import pytest

from hub.ingest import create_app
from hub.signing import sign

FIXTURES = Path(__file__).parent / "fixtures"
SECRET = "whsec_stripe_cli_test"


def cli_signature(body: bytes) -> str:
    # stripe listen sends a v1 (HMAC-SHA256) and a v0 (legacy) signature; only v1 is checked
    return sign(SECRET, body, int(time.time())) + ",v0=" + "0" * 64


@pytest.fixture
async def client(pool, test_dsn):
    app = create_app(test_dsn, secrets={"stripe": SECRET})
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
            yield c


@pytest.mark.parametrize(
    "fixture,subject",
    [("stripe_customer_updated.json", "customer:cus_RYhq7bEMk0aBcD"), ("stripe_balance_available.json", "balance")],
)
async def test_stripe_cli_event_is_accepted(client, pool, fixture, subject):
    body = (FIXTURES / fixture).read_bytes()  # raw bytes, as Stripe sends them (whitespace matters for the HMAC)
    resp = await client.post("/webhooks/stripe", content=body,
                             headers={"stripe-signature": cli_signature(body), "content-type": "application/json"})
    assert resp.status_code == 202, resp.text
    async with pool.acquire() as conn:
        payload = await conn.fetchval("SELECT payload FROM outbox")
    event = json.loads(body)
    assert payload["subject"] == subject
    assert payload["type"] == event["type"]
    assert payload["idempotency_key"] == event["id"]


async def test_stripe_cli_retry_of_same_event_is_a_duplicate(client):
    body = (FIXTURES / "stripe_customer_updated.json").read_bytes()
    statuses = []
    for _ in range(2):  # Stripe re-signs each attempt with a new timestamp
        resp = await client.post("/webhooks/stripe", content=body, headers={"stripe-signature": cli_signature(body)})
        statuses.append(resp.status_code)
    assert statuses == [202, 200]


async def test_reformatted_body_fails_the_signature(client):
    body = (FIXTURES / "stripe_customer_updated.json").read_bytes()
    compact = json.dumps(json.loads(body)).encode()  # same JSON, different bytes
    resp = await client.post("/webhooks/stripe", content=compact, headers={"stripe-signature": cli_signature(body)})
    assert resp.status_code == 401
