"""Pollers: pull changes from systems that don't push (Gmail, the ERP) into the outbox, as asyncio tasks.

Every poller keeps a cursor in `poller_checkpoints`. A page of changes is written to the outbox **in the same DB
transaction** that advances the cursor:
  - crash before the commit -> nothing written, the cursor did not move, the page is read again;
  - crash after the commit  -> the next poll starts after that page;
  - a page read twice (resync, overlap) -> the unique (source, idempotency_key) drops the repeats.
So nothing is skipped and nothing is recorded twice. The cursor update is a compare-and-set: if two instances
run by mistake, the slower one's transaction is rolled back (CheckpointConflict) instead of moving the cursor back.

Backpressure: before each page the poller checks the outbox lag and stops early if it is too high; the cursor
stays at the last committed page, so the rest is picked up later.

    python -m hub.pollers          (runs every poller that has a URL configured)
"""

import asyncio
import logging
import random
import signal
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import asyncpg
import httpx
from opentelemetry import trace
from opentelemetry.context import Context

from hub import metrics
from hub.backpressure import Limits, OutboxMonitor
from hub.config import Settings, get_settings
from hub.db import create_pool
from hub.events import Event, erp_order_event, gmail_message_event
from hub.outbox import insert_event
from hub.telemetry import current_trace_headers, quiet, setup_telemetry, shutdown_telemetry

log = logging.getLogger(__name__)
tracer = trace.get_tracer("hub.pollers")

Cursor = dict[str, Any]


class CheckpointConflict(Exception):
    """Another instance moved the cursor first; this page's writes were rolled back."""


async def load_checkpoint(pool: asyncpg.Pool, name: str) -> Cursor | None:
    async with pool.acquire() as conn:
        return await conn.fetchval("SELECT cursor FROM poller_checkpoints WHERE name = $1", name)


async def _save_checkpoint(conn: asyncpg.Connection, name: str, old: Cursor | None, new: Cursor) -> None:
    if old is None:
        ok = await conn.fetchval(
            "INSERT INTO poller_checkpoints (name, cursor) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING true",
            name, new,
        )
    else:
        ok = await conn.fetchval(
            "UPDATE poller_checkpoints SET cursor = $3, updated_at = now() WHERE name = $1 AND cursor = $2 "
            "RETURNING true",
            name, old, new,
        )
    if not ok:
        raise CheckpointConflict(f"checkpoint {name} was moved by someone else")


async def commit_page(pool: asyncpg.Pool, name: str, old: Cursor | None, new: Cursor,
                      items: list[tuple[Event, dict[str, Any]]]) -> int:
    """Write the page's events to the outbox and advance the cursor, atomically. Returns how many were new.

    A page with events starts a trace (`<poller> page`) that the relay and the consumer continue."""
    if not items:
        async with pool.acquire() as conn, conn.transaction():
            await _save_checkpoint(conn, name, old, new)
        return 0
    with tracer.start_as_current_span(f"{name} page", context=Context()) as span:
        span.set_attribute("poller.items", len(items))
        trace_headers = current_trace_headers()
        async with pool.acquire() as conn, conn.transaction():
            new_events = 0
            for event, raw in items:
                new_events += await insert_event(conn, event, {"x-poller": name}, raw, trace_headers)
            await _save_checkpoint(conn, name, old, new)
        span.set_attribute("poller.new_events", new_events)
    return new_events


class Poller:
    name: str
    interval_s: float

    def __init__(self, pool: asyncpg.Pool, monitor: OutboxMonitor | None = None):
        self.pool = pool
        self.monitor = monitor

    async def poll_once(self) -> int:
        raise NotImplementedError

    async def _may_continue(self) -> bool:
        if self.monitor is None:
            return True
        lag = await self.monitor.overloaded()
        if lag is not None:
            log.warning("%s: pausing, outbox backlog %d, oldest %.1fs", self.name, lag.backlog, lag.oldest_age_s)
        return lag is None


class GmailPoller(Poller):
    """Incremental sync with users.history.list (cursor = historyId); full resync when the history expired."""

    def __init__(self, pool: asyncpg.Pool, http: httpx.AsyncClient, user: str = "me", page_size: int = 100,
                 concurrency: int = 8, initial_sync_max: int = 500, interval_s: float = 2.0,
                 monitor: OutboxMonitor | None = None):
        super().__init__(pool, monitor)
        self.http = http
        self.user = user
        self.name = f"gmail:{user}"
        self.page_size = page_size
        self.concurrency = concurrency
        self.initial_sync_max = initial_sync_max
        self.interval_s = interval_s
        self.mailbox: str | None = None

    def _url(self, path: str) -> str:
        return f"/gmail/v1/users/{self.user}/{path}"

    async def _profile(self) -> dict[str, Any]:
        resp = await self.http.get(self._url("profile"))
        resp.raise_for_status()
        profile = resp.json()
        self.mailbox = profile["emailAddress"]
        return profile

    async def poll_once(self) -> int:
        cursor = await load_checkpoint(self.pool, self.name)
        if self.mailbox is None:
            await self._profile()
        if cursor is None:
            return await self._full_sync(None)
        total, page_token = 0, None
        while True:
            params: dict[str, Any] = {"startHistoryId": cursor["history_id"], "maxResults": self.page_size,
                                      "historyTypes": "messageAdded"}
            if page_token:
                params["pageToken"] = page_token
            resp = await self.http.get(self._url("history"), params=params)
            if resp.status_code == 404:  # history no longer available for that id: resync
                log.warning("%s: history %s expired, full resync", self.name, cursor["history_id"])
                return total + await self._full_sync(cursor)
            resp.raise_for_status()
            body = resp.json()
            records = body.get("history", [])
            ids = list(dict.fromkeys(m["message"]["id"] for h in records for m in h.get("messagesAdded", [])))
            page_token = body.get("nextPageToken")
            # Mid-way through the pages the cursor is the last record read; at the end, the mailbox's historyId.
            new_cursor = {"history_id": records[-1]["id"] if page_token else body["historyId"]}
            if not ids and new_cursor == cursor:
                return total
            total += await commit_page(self.pool, self.name, cursor, new_cursor, await self._fetch(ids))
            cursor = new_cursor
            if not page_token or not await self._may_continue():
                return total

    async def _full_sync(self, old: Cursor | None) -> int:
        # historyId first: anything that arrives while we list is picked up by the next incremental poll.
        history_id = (await self._profile())["historyId"]
        ids: list[str] = []
        page_token = None
        while len(ids) < self.initial_sync_max:
            params: dict[str, Any] = {"maxResults": min(self.page_size, self.initial_sync_max - len(ids))}
            if page_token:
                params["pageToken"] = page_token
            resp = await self.http.get(self._url("messages"), params=params)
            resp.raise_for_status()
            body = resp.json()
            ids += [m["id"] for m in body.get("messages", [])]
            page_token = body.get("nextPageToken")
            if not page_token:
                break
        new_cursor = {"history_id": history_id, "full_sync_at": datetime.now(UTC).isoformat()}
        return await commit_page(self.pool, self.name, old, new_cursor, await self._fetch(ids))

    async def _fetch(self, ids: list[str]) -> list[tuple[Event, dict[str, Any]]]:
        """messages.get for each id, at most `concurrency` at a time; messages deleted meanwhile are skipped."""
        sem = asyncio.Semaphore(self.concurrency)

        async def one(message_id: str) -> tuple[Event, dict[str, Any]] | None:
            async with sem:
                resp = await self.http.get(self._url(f"messages/{message_id}"),
                                           params={"format": "metadata", "metadataHeaders": ["From", "Subject"]})
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            message = resp.json()
            return gmail_message_event(message, self.mailbox or self.user), message

        results = await asyncio.gather(*(one(i) for i in ids))
        return [r for r in results if r is not None]


class ErpOrderPoller(Poller):
    """Keyset pagination over (updated_at, id): equal timestamps on a page boundary are neither skipped nor
    repeated. One event per order version."""

    name = "erp:orders"

    def __init__(self, pool: asyncpg.Pool, http: httpx.AsyncClient, page_size: int = 100, interval_s: float = 2.0,
                 monitor: OutboxMonitor | None = None):
        super().__init__(pool, monitor)
        self.http = http
        self.page_size = page_size
        self.interval_s = interval_s

    async def poll_once(self) -> int:
        cursor = await load_checkpoint(self.pool, self.name)
        total = 0
        while True:
            params: dict[str, Any] = {"limit": self.page_size}
            if cursor is not None:
                params |= {"updated_after": cursor["updated_after"], "after_id": cursor["after_id"]}
            resp = await self.http.get("/orders", params=params)
            resp.raise_for_status()
            body = resp.json()
            orders = body.get("orders", [])
            if not orders:
                return total
            last = orders[-1]
            new_cursor = {"updated_after": last["updated_at"], "after_id": last["id"]}
            total += await commit_page(self.pool, self.name, cursor, new_cursor,
                                       [(erp_order_event(o), o) for o in orders])
            cursor = new_cursor
            if not body.get("has_more") or not await self._may_continue():
                return total


async def run_poller(poller: Poller, stop: asyncio.Event,
                     sleep: Callable[[float], Awaitable[None]] | None = None, max_backoff: float = 60.0) -> None:
    async def default_sleep(seconds: float) -> None:
        try:
            await asyncio.wait_for(stop.wait(), timeout=seconds)
        except TimeoutError:
            pass

    sleep = sleep or default_sleep
    failures = 0
    while not stop.is_set():
        with quiet():
            may_continue = await poller._may_continue()
        if not may_continue:
            metrics.POLLS.labels(poller.name, "skipped_backpressure").inc()
            await sleep(poller.interval_s)
            continue
        try:
            with quiet():  # a poll that finds nothing leaves no trace; a page with events starts one
                new = await poller.poll_once()
        except CheckpointConflict as exc:
            metrics.POLLS.labels(poller.name, "conflict").inc()
            log.warning("%s: %s; re-reading the cursor", poller.name, exc)
            continue
        except Exception as exc:
            metrics.POLLS.labels(poller.name, "error").inc()
            failures += 1
            delay = min(max_backoff, poller.interval_s * 2**failures) * random.uniform(0.5, 1.0)
            log.warning("%s: poll failed (%d in a row): %r; retry in %.1fs", poller.name, failures, exc, delay)
            await sleep(delay)
            continue
        failures = 0
        metrics.POLLS.labels(poller.name, "ok").inc()
        metrics.POLLED_EVENTS.labels(poller.name).inc(new)
        metrics.POLLER_LAST_SUCCESS.labels(poller.name).set(time.time())
        if new:
            log.info("%s: %d new events", poller.name, new)
        await sleep(poller.interval_s)


async def main(settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)  # one line per request is too noisy
    setup_telemetry("hub-pollers")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass

    pool = await create_pool(settings.database_url)
    monitor = OutboxMonitor(pool, Limits(settings.outbox_max_backlog, settings.outbox_max_age_s,
                                         settings.outbox_lag_refresh_s))
    clients: list[httpx.AsyncClient] = []
    pollers: list[Poller] = []
    if settings.gmail_url:
        http = httpx.AsyncClient(base_url=settings.gmail_url, timeout=10)
        clients.append(http)
        pollers.append(GmailPoller(pool, http, settings.gmail_user, settings.gmail_page_size,
                                   settings.gmail_fetch_concurrency, settings.poller_initial_sync_max,
                                   settings.gmail_poll_interval_s, monitor))
    if settings.erp_url:
        http = httpx.AsyncClient(base_url=settings.erp_url, timeout=10)
        clients.append(http)
        pollers.append(ErpOrderPoller(pool, http, settings.erp_poll_page_size, settings.erp_poll_interval_s, monitor))
    try:
        if not pollers:
            log.warning("no poller configured (set HUB_GMAIL_URL and/or HUB_ERP_URL)")
            return
        metrics.serve(settings.metrics_port)
        log.info("pollers started: %s", [p.name for p in pollers])
        async with asyncio.TaskGroup() as tg:  # one task per poller; a crash in one cancels the others
            for poller in pollers:
                tg.create_task(run_poller(poller, stop), name=poller.name)
    finally:
        for http in clients:
            await http.aclose()
        await pool.close()
        shutdown_telemetry()


if __name__ == "__main__":
    asyncio.run(main())
