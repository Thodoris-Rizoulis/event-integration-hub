"""Outbox lag as the backpressure signal for everything that writes into the outbox.

If Kafka or the relay falls behind, unpublished rows pile up in Postgres. Before that hurts the database, the
writers slow down: the ingest answers `503 Retry-After` (webhook senders such as Stripe retry later, so nothing is
lost) and the pollers skip their cycle (their cursor stays where it is, so nothing is skipped).
"""

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass

import asyncpg


@dataclass(frozen=True)
class OutboxLag:
    backlog: int  # unpublished rows (counted up to max_backlog + 1)
    oldest_age_s: float  # age of the oldest unpublished row, 0 if none


@dataclass(frozen=True)
class Limits:
    max_backlog: int = 5000
    max_age_s: float = 30.0
    refresh_s: float = 1.0

    def exceeded(self, lag: OutboxLag) -> bool:
        return lag.backlog > self.max_backlog or lag.oldest_age_s > self.max_age_s


class OutboxMonitor:
    """Reads the outbox lag, at most once per `refresh_s` (shared by all requests of a process)."""

    def __init__(self, pool: asyncpg.Pool, limits: Limits, clock: Callable[[], float] = time.monotonic):
        self.pool = pool
        self.limits = limits
        self.clock = clock
        self._lock = asyncio.Lock()
        self._last: OutboxLag | None = None
        self._read_at = float("-inf")

    async def lag(self) -> OutboxLag:
        if self.clock() - self._read_at < self.limits.refresh_s and self._last is not None:
            return self._last
        async with self._lock:  # one query, however many requests are waiting
            if self.clock() - self._read_at < self.limits.refresh_s and self._last is not None:
                return self._last
            async with self.pool.acquire() as conn:
                # Both use the partial index on unpublished rows; the count stops at the limit.
                row = await conn.fetchrow(
                    """
                    SELECT
                      (SELECT count(*) FROM (SELECT 1 FROM outbox WHERE published_at IS NULL LIMIT $1) t) AS backlog,
                      (SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)
                         FROM outbox WHERE published_at IS NULL) AS age
                    """,
                    self.limits.max_backlog + 1,
                )
            self._last = OutboxLag(int(row["backlog"]), float(row["age"]))
            self._read_at = self.clock()
            return self._last

    async def overloaded(self) -> OutboxLag | None:
        """The current lag if a limit is passed, else None."""
        lag = await self.lag()
        return lag if self.limits.exceeded(lag) else None
