"""asyncpg pool and schema migration."""

import asyncio
import json
import logging
from importlib.resources import files

import asyncpg

from hub.config import get_settings

log = logging.getLogger(__name__)


async def _init_connection(conn: asyncpg.Connection) -> None:
    # jsonb <-> Python dict, so callers never deal with JSON strings.
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str | None = None, **kwargs) -> asyncpg.Pool:
    kwargs = {"min_size": 1, "max_size": 10, **kwargs}
    return await asyncpg.create_pool(dsn or get_settings().database_url, init=_init_connection, **kwargs)


async def migrate(pool: asyncpg.Pool) -> None:
    sql = files("hub").joinpath("schema.sql").read_text(encoding="utf-8")
    async with pool.acquire() as conn:
        # Serialize concurrent migrations (several containers starting at once).
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(4242)")
            await conn.execute(sql)
    log.info("schema migrated")


async def _main() -> None:
    logging.basicConfig(level=logging.INFO)
    for attempt in range(30):
        try:
            pool = await create_pool()
            break
        except (OSError, asyncpg.PostgresError) as exc:
            log.warning("database not ready (%s), retry %d", exc, attempt)
            await asyncio.sleep(1)
    else:
        raise SystemExit("database never became ready")
    try:
        await migrate(pool)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(_main())
