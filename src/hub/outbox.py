"""Ingest side of the transactional outbox."""

from collections.abc import Mapping
from typing import Any

import asyncpg

from hub.events import Event


async def record_webhook(
    pool: asyncpg.Pool,
    event: Event,
    headers: Mapping[str, str],
    body: dict[str, Any],
    trace_headers: Mapping[str, str],
) -> bool:
    """Store the raw webhook and its outbox event atomically.

    Returns True if this is a new event, False if it was already recorded (duplicate delivery).
    The unique keys decide, so concurrent duplicates are safe too.
    """
    async with pool.acquire() as conn, conn.transaction():
        inserted = await conn.fetchval(
            """
            INSERT INTO inbound_webhooks (event_id, source, idempotency_key, headers, body)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT DO NOTHING
            RETURNING true
            """,
            event.event_id,
            event.source,
            event.idempotency_key,
            dict(headers),
            body,
        )
        if not inserted:
            return False
        await conn.execute(
            """
            INSERT INTO outbox (event_id, source, idempotency_key, kafka_key, payload, trace_headers)
            VALUES ($1, $2, $3, $4, $5, $6)
            """,
            event.event_id,
            event.source,
            event.idempotency_key,
            event.kafka_key,
            event.model_dump(mode="json"),
            dict(trace_headers),
        )
        return True
