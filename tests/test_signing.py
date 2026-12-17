import httpx
import pytest

from hub.ingest import create_app
from hub.signing import InvalidSignature, sign, verify
from tests.conftest import stripe_event

SECRET = "whsec_test"
BODY = b'{"id": "evt_1"}'
NOW = 1_800_000_000


def test_valid_signature():
    verify(SECRET, BODY, sign(SECRET, BODY, NOW), now=NOW + 10)


def test_rotation_any_v1_may_match():
    good = sign(SECRET, BODY, NOW).split(",")[1]
    verify(SECRET, BODY, f"t={NOW},v1={'0' * 64},{good}", now=NOW)


@pytest.mark.parametrize(
    "header,now",
    [
        (None, NOW),  # missing
        ("garbage", NOW),  # malformed
        (f"t={NOW}", NOW),  # no v1
        ("t=abc,v1=00", NOW),  # bad timestamp
        (sign("other_secret", BODY, NOW), NOW),  # wrong secret
        (sign(SECRET, b'{"id": "evt_2"}', NOW), NOW),  # body tampered
        (sign(SECRET, BODY, NOW), NOW + 301),  # too old (replay)
        (sign(SECRET, BODY, NOW + 301), NOW),  # from the future
    ],
)
def test_invalid_signatures(header, now):
    with pytest.raises(InvalidSignature):
        verify(SECRET, BODY, header, now=now)


@pytest.fixture
async def signed_client(pool, test_dsn):
    app = create_app(test_dsn, secrets={"stripe": SECRET})
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
            yield c


async def outbox_count(pool) -> int:
    async with pool.acquire() as conn:
        return await conn.fetchval("SELECT count(*) FROM outbox")


async def test_ingest_accepts_signed_and_rejects_unsigned(signed_client, pool):
    import json

    body = json.dumps(stripe_event("evt_signed")).encode()
    unsigned = await signed_client.post("/webhooks/stripe", content=body)
    tampered = await signed_client.post(
        "/webhooks/stripe", content=body.replace(b"evt_signed", b"evt_forged"),
        headers={"Stripe-Signature": sign(SECRET, body)},
    )
    assert (unsigned.status_code, tampered.status_code) == (401, 401)
    assert await outbox_count(pool) == 0
    ok = await signed_client.post("/webhooks/stripe", content=body, headers={"Stripe-Signature": sign(SECRET, body)})
    assert ok.status_code == 202
    assert await outbox_count(pool) == 1


async def test_source_without_secret_is_not_verified(signed_client, pool):
    resp = await signed_client.post("/webhooks/generic", json={"type": "t", "subject": "s"},
                                    headers={"Idempotency-Key": "k"})
    assert resp.status_code == 202
