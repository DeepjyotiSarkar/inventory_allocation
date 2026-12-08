"""Connection pool, migrations and the retry helper for transient lock conflicts."""
from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path
from typing import Awaitable, Callable, TypeVar

import asyncpg

from .metrics import metrics

T = TypeVar("T")

# Errors that mean "another transaction got in the way; try again", never "bad data".
RETRYABLE = (
    asyncpg.exceptions.DeadlockDetectedError,
    asyncpg.exceptions.SerializationError,
    asyncpg.exceptions.LockNotAvailableError,
)

MIGRATION_LOCK_ID = 7_310_001


async def _init_conn(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str, min_size: int, max_size: int) -> asyncpg.Pool:
    last: Exception | None = None
    for _ in range(60):  # wait for Postgres during `docker compose up`
        try:
            return await asyncpg.create_pool(dsn, min_size=min_size, max_size=max_size, init=_init_conn,
                                             command_timeout=60)
        except (OSError, asyncpg.exceptions.CannotConnectNowError,
                asyncpg.exceptions.InvalidCatalogNameError) as exc:
            last = exc
            await asyncio.sleep(1)
    raise RuntimeError(f"database not reachable: {last}")


async def migrate(pool: asyncpg.Pool) -> None:
    """Apply schema.sql exactly once even when both replicas boot together."""
    sql = (Path(__file__).parent / "schema.sql").read_text()
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1)", MIGRATION_LOCK_ID)
        try:
            await conn.execute(sql)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", MIGRATION_LOCK_ID)


async def with_retries(fn: Callable[[int], Awaitable[T]], attempts: int = 8) -> T:
    """Run fn(attempt) and retry on deadlock / serialization / NOWAIT failures with jittered backoff."""
    for attempt in range(attempts):
        try:
            return await fn(attempt)
        except RETRYABLE:
            metrics.inc("db_conflict_retries")
            if attempt == attempts - 1:
                raise
            await asyncio.sleep(random.uniform(0, 0.005 * (2 ** attempt)))
    raise AssertionError("unreachable")
