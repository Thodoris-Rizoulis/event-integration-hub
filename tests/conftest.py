"""Test fixtures. Tests use their own database (hub_test) on the same Postgres server, recreated per session
and truncated per test, so they never touch the data of the running stack."""

import json
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import uuid4

import asyncpg
import pytest

from hub.db import create_pool, migrate
from hub.events import Event, make_event_id

ADMIN_DSN = os.getenv("TEST_ADMIN_DATABASE_URL", "postgresql://hub:hub@localhost:5433/postgres")
TEST_DB = "hub_test"
TEST_DSN = ADMIN_DSN.rsplit("/", 1)[0] + f"/{TEST_DB}"

_schema_ready = False


async def _ensure_test_db() -> None:
    global _schema_ready
    if _schema_ready:
        return
    admin = await asyncpg.connect(ADMIN_DSN)
    try:
        if not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", TEST_DB):
            await admin.execute(f'CREATE DATABASE "{TEST_DB}"')
    finally:
        await admin.close()
    pool = await create_pool(TEST_DSN)
    try:
        await migrate(pool)
    finally:
        await pool.close()
    _schema_ready = True


@pytest.fixture
def test_dsn() -> str:
    return TEST_DSN


@pytest.fixture
async def pool():
    await _ensure_test_db()
    pool = await create_pool(TEST_DSN)
    async with pool.acquire() as conn:
        await conn.execute("TRUNCATE inbound_webhooks, outbox, processed_events, entity_state, poller_checkpoints")
    yield pool
    await pool.close()


def stripe_event(event_key: str | None = None, customer: str = "cus_1", created: int = 1_765_000_000,
                 email: str = "a@example.com") -> dict:
    return {
        "id": event_key or f"evt_{uuid4().hex[:16]}",
        "object": "event",
        "type": "customer.updated",
        "created": created,
        "data": {"object": {"id": customer, "object": "customer", "email": email}},
    }


def make_event(key: str = "k1", subject: str = "customer:c1", occurred: datetime | None = None,
               data: dict | None = None) -> Event:
    return Event(
        event_id=make_event_id("generic", key),
        source="generic",
        type="customer.updated",
        subject=subject,
        idempotency_key=key,
        occurred_at=occurred or datetime(2026, 12, 1, tzinfo=UTC),
        data=data or {"n": 1},
    )


# --- Kafka-less helpers for consumer tests -------------------------------------------------------------------

@dataclass
class Record:
    """Stand-in for aiokafka's ConsumerRecord."""

    value: bytes
    offset: int = 0
    topic: str = "events.v1"
    partition: int = 0
    key: bytes | None = b"generic|customer:c1"
    headers: list = field(default_factory=list)


def encoded(ev: Event) -> bytes:
    return json.dumps(ev.model_dump(mode="json")).encode()


class ForwardRecorder:
    """Fake producer for MessageHandler: records what would be produced; can be made to fail."""

    def __init__(self, fail: bool = False):
        self.sent: list[tuple[str, bytes | None, bytes, list]] = []
        self.fail = fail

    async def __call__(self, topic, key, value, headers):
        if self.fail:
            raise RuntimeError("kafka down")
        self.sent.append((topic, key, value, headers))

    def as_records(self, topic: str | None = None) -> list[Record]:
        return [Record(value=v, key=k, headers=h, topic=t, offset=i)
                for i, (t, k, v, h) in enumerate(self.sent) if topic is None or t == topic]


class SleepRecorder:
    def __init__(self):
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)
