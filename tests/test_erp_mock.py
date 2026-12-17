"""The mock ERP must itself be a correct idempotent receiver, or the downstream tests prove nothing."""

import asyncio

import httpx
import pytest

from hub import erp_mock
from hub.erp import ErpClient
from hub.errors import PermanentError, TransientError


@pytest.fixture
async def erp():
    app = erp_mock.create_app(erp_mock.Faults(latency_ms=20))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://erp") as c:
        yield c, app.state.erp


async def test_same_key_applied_once_and_replayed(erp):
    c, state = erp
    r1 = await c.put("/customers/c1", json={"v": 1}, headers={"Idempotency-Key": "k"})
    r2 = await c.put("/customers/c1", json={"v": 1}, headers={"Idempotency-Key": "k"})
    assert r1.status_code == r2.status_code == 200
    assert r2.headers["Idempotent-Replayed"] == "true"
    assert state.applies == {"k": 1}


async def test_concurrent_same_key_applied_once(erp):
    c, state = erp
    rs = await asyncio.gather(
        *(c.put("/customers/c1", json={"v": 1}, headers={"Idempotency-Key": "k"}) for _ in range(10))
    )
    assert all(r.status_code == 200 for r in rs)
    assert state.applies == {"k": 1}


async def test_failures_are_not_stored(erp):
    c, state = erp
    await c.put("/admin/faults/customers/c1", json={"status": 503, "times": 1})
    r1 = await c.put("/customers/c1", json={}, headers={"Idempotency-Key": "k"})
    r2 = await c.put("/customers/c1", json={}, headers={"Idempotency-Key": "k"})
    assert (r1.status_code, r2.status_code) == (503, 200)
    assert state.applies == {"k": 1}


async def test_missing_key_rejected(erp):
    c, _ = erp
    assert (await c.put("/customers/c1", json={})).status_code == 400


@pytest.mark.parametrize(
    "status,error", [(503, TransientError), (500, TransientError), (429, TransientError), (422, PermanentError),
                     (404, PermanentError)]
)
async def test_client_classifies_errors(status, error):
    app = erp_mock.create_app(erp_mock.Faults(customers={"c1": erp_mock.CustomerFault(status=status)}))
    client = ErpClient("http://erp", transport=httpx.ASGITransport(app=app))
    with pytest.raises(error):
        await client.upsert_customer("c1", {}, "k")
    await client.close()


@pytest.mark.parametrize("exc", [httpx.ReadTimeout("slow"), httpx.ConnectError("refused")])
async def test_client_timeouts_and_network_errors_are_transient(exc):
    def raise_(request):
        raise exc

    client = ErpClient("http://erp", transport=httpx.MockTransport(raise_))
    with pytest.raises(TransientError):
        await client.upsert_customer("c1", {}, "k")
    await client.close()
