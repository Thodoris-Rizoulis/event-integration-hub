"""Pollers: cursor and outbox rows move together, so a crash never skips or doubles a change."""

import asyncio
from datetime import UTC, datetime

import httpx
import pytest

from hub import gmail_mock, erp_mock
from hub.backpressure import Limits, OutboxMonitor
from hub.pollers import CheckpointConflict, ErpOrderPoller, GmailPoller, load_checkpoint, run_poller
from tests.conftest import make_event


@pytest.fixture
async def gmail():
    app = gmail_mock.create_app(gmail_mock.Faults())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gmail") as client:
        client.state = app.state.gmail
        yield client


@pytest.fixture
async def erp():
    app = erp_mock.create_app(erp_mock.Faults())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://erp") as client:
        yield client


async def outbox(pool, source):
    async with pool.acquire() as conn:
        return await conn.fetch("SELECT idempotency_key, payload FROM outbox WHERE source = $1 ORDER BY created_at",
                                source)


async def new_mail(gmail, count=1, **kw):
    resp = await gmail.post("/admin/messages", json={"count": count, **kw})
    return [m["id"] for m in resp.json()["messages"]]


# --- Gmail ---------------------------------------------------------------------------------------------------------


async def test_gmail_first_run_is_a_full_sync_then_incremental(pool, gmail):
    old = await new_mail(gmail, 3)
    poller = GmailPoller(pool, gmail, page_size=2)
    assert await poller.poll_once() == 3
    cursor = await load_checkpoint(pool, "gmail:me")
    assert cursor["history_id"] == str(gmail.state.history_id)

    assert await poller.poll_once() == 0  # nothing new
    fresh = await new_mail(gmail, 5, sender="bob@example.com")
    assert await poller.poll_once() == 5  # 3 history pages of 2, cursor committed per page
    rows = await outbox(pool, "gmail")
    assert len(rows) == 8 and {r["payload"]["data"]["id"] for r in rows} == set(old + fresh)
    ev = rows[-1]["payload"]
    assert ev["type"] == "message.added" and ev["subject"].startswith("thread:")
    assert ev["data"]["from"] == "bob@example.com" and ev["data"]["mailbox"] == "demo@example.com"


async def test_gmail_crash_before_commit_rereads_the_page_without_duplicates(pool, gmail, monkeypatch):
    poller = GmailPoller(pool, gmail)
    await poller.poll_once()  # empty mailbox: cursor set
    before = await load_checkpoint(pool, "gmail:me")
    await new_mail(gmail, 4)

    import hub.pollers as pollers

    real = pollers._save_checkpoint

    async def crash(*args):
        raise ConnectionResetError("killed between outbox insert and cursor update")

    monkeypatch.setattr(pollers, "_save_checkpoint", crash)
    with pytest.raises(ConnectionResetError):
        await poller.poll_once()
    assert await outbox(pool, "gmail") == []  # rolled back together with the cursor
    assert await load_checkpoint(pool, "gmail:me") == before

    monkeypatch.setattr(pollers, "_save_checkpoint", real)
    assert await poller.poll_once() == 4
    assert await poller.poll_once() == 0
    assert len(await outbox(pool, "gmail")) == 4


async def test_gmail_expired_history_triggers_resync_and_dedups(pool, gmail):
    poller = GmailPoller(pool, gmail)
    await new_mail(gmail, 3)
    await poller.poll_once()
    await new_mail(gmail, 2)
    old_cursor = await load_checkpoint(pool, "gmail:me")
    await gmail.post("/admin/expire-history")  # the cursor is now too old: history.list answers 404
    assert await poller.poll_once() == 2  # full resync: 5 listed, the 3 known ones are dropped by the unique key
    assert len(await outbox(pool, "gmail")) == 5
    cursor = await load_checkpoint(pool, "gmail:me")
    assert cursor != old_cursor and "full_sync_at" in cursor


async def test_gmail_skips_messages_deleted_before_fetch(pool, gmail):
    poller = GmailPoller(pool, gmail)
    await poller.poll_once()
    ids = await new_mail(gmail, 3)
    await gmail.delete(f"/admin/messages/{ids[1]}")
    assert await poller.poll_once() == 2
    assert await poller.poll_once() == 0  # the cursor still moved past it


async def test_gmail_metadata_fetches_are_bounded(pool, gmail):
    poller = GmailPoller(pool, gmail, page_size=100, concurrency=3)
    await poller.poll_once()
    await new_mail(gmail, 30)
    assert await poller.poll_once() == 30
    assert 1 < gmail.state.max_gets_in_flight <= 3  # concurrent, but never more than the semaphore allows


async def test_two_gmail_pollers_at_once_record_each_message_once(pool, gmail):
    await GmailPoller(pool, gmail).poll_once()
    await new_mail(gmail, 10)
    results = await asyncio.gather(GmailPoller(pool, gmail, page_size=3).poll_once(),
                                   GmailPoller(pool, gmail, page_size=3).poll_once(), return_exceptions=True)
    assert all(isinstance(r, int | CheckpointConflict) for r in results)
    while await GmailPoller(pool, gmail, page_size=3).poll_once():  # whoever lost catches up
        pass
    keys = [r["idempotency_key"] for r in await outbox(pool, "gmail")]
    assert len(keys) == len(set(keys)) == 10


# --- ERP orders --------------------------------------------------------------------------------------------------


async def test_erp_keyset_pagination_does_not_skip_equal_timestamps(pool, erp):
    """Five orders share one updated_at and a page boundary falls inside them: a `updated_at > cursor` poller
    would lose some. (updated_at, id) keyset does not."""
    same = datetime(2026, 12, 1, 12, 0, tzinfo=UTC).isoformat()
    for i in range(5):
        await erp.post("/admin/orders", json={"id": f"ord_{i}", "status": "open", "total": i, "updated_at": same})
    poller = ErpOrderPoller(pool, erp, page_size=2)
    assert await poller.poll_once() == 5
    assert await poller.poll_once() == 0
    assert sorted(r["payload"]["subject"] for r in await outbox(pool, "erp")) == [f"order:ord_{i}" for i in range(5)]


async def test_erp_order_update_is_a_new_event_and_never_synced_back(pool, erp):
    created = (await erp.post("/admin/orders", json={"total": 10})).json()["orders"][0]
    poller = ErpOrderPoller(pool, erp)
    assert await poller.poll_once() == 1
    await erp.post("/admin/orders", json={"id": created["id"], "status": "paid", "total": 10})
    assert await poller.poll_once() == 1
    rows = await outbox(pool, "erp")
    assert [r["payload"]["type"] for r in rows] == ["order.created", "order.updated"]
    assert [r["idempotency_key"] for r in rows] == [f"order:{created['id']}:v1", f"order:{created['id']}:v2"]


# --- run loop and backpressure -----------------------------------------------------------------------------------


async def test_poller_waits_while_outbox_is_overloaded(pool, gmail):
    from hub.outbox import record_webhook

    for i in range(3):  # unpublished backlog above the limit
        await record_webhook(pool, make_event(key=f"b{i}", subject=f"customer:b{i}"), {}, {}, {})
    monitor = OutboxMonitor(pool, Limits(max_backlog=2, max_age_s=999, refresh_s=0))
    poller = GmailPoller(pool, gmail, interval_s=0.01, monitor=monitor)
    await new_mail(gmail, 2)
    stop = asyncio.Event()
    sleeps = []
    requests_while_overloaded = None

    async def sleep(s):
        nonlocal requests_while_overloaded
        sleeps.append(s)
        if len(sleeps) == 3:
            requests_while_overloaded = gmail.state.requests
            async with pool.acquire() as conn:  # the relay catches up
                await conn.execute("UPDATE outbox SET published_at = now()")
        if len(sleeps) >= 5:
            stop.set()

    await asyncio.wait_for(run_poller(poller, stop, sleep=sleep), 5)
    assert requests_while_overloaded == 0  # did not even call Gmail while the outbox was over the limit
    assert len(await outbox(pool, "gmail")) == 2  # polled once the backlog cleared


async def test_poller_backs_off_on_source_errors(pool, gmail):
    await gmail.post("/admin/faults", json={"failure_rate": 1.0})
    poller = GmailPoller(pool, gmail, interval_s=0.5)
    stop = asyncio.Event()
    sleeps = []

    async def sleep(s):
        sleeps.append(s)
        if len(sleeps) == 4:
            stop.set()

    await asyncio.wait_for(run_poller(poller, stop, sleep=sleep), 5)
    assert len(sleeps) == 4 and max(sleeps) > 0.5  # exponential, jittered
