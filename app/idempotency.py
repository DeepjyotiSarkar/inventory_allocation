"""Idempotency-Key handling for every write.

Guarantees
  * Same key + same body  -> the original status code and body, byte-for-byte, forever.
  * Same key + other body -> 422 (a client bug we refuse to paper over).
  * Replay while the first call is still running -> the replay waits for the first call's result.

Mechanism
  The key is claimed by INSERT ... ON CONFLICT DO NOTHING as the *first* statement of the
  transaction that does the work. Postgres makes a concurrent inserter of the same unique key
  wait until the first transaction commits or aborts, so a duplicate that arrives mid-flight
  blocks right there and then reads the committed response. For single-transaction writes
  (reserve, release) the response is committed atomically with the effect. For checkout, which
  spans an external payment call, the key row is committed with the order (the saga) and the
  response is filled in when the saga first reaches a reportable state; replays poll for it,
  and if the original owner died, they derive it from the persisted order state
  (first-writer-wins via `WHERE status_code IS NULL`).
"""
from __future__ import annotations

import asyncio
import hashlib
import json
from typing import Awaitable, Callable, Optional

import asyncpg

from .errors import IdempotencyKeyReused, StillProcessing
from .metrics import metrics


class Duplicate(Exception):
    """Raised inside a transaction when the key already exists; the transaction rolls back."""


def request_hash(body) -> str:
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()


async def claim(conn: asyncpg.Connection, scope: str, key: str, req_hash: str,
                status_code: Optional[int] = None, response: Optional[dict] = None,
                resource_id: Optional[str] = None) -> None:
    row = await conn.fetchrow(
        """INSERT INTO idempotency_keys (scope, key, request_hash, status_code, response, resource_id, completed_at)
           VALUES ($1,$2,$3,$4,$5,$6, CASE WHEN $4::int IS NULL THEN NULL ELSE now() END)
           ON CONFLICT (scope, key) DO NOTHING RETURNING key""",
        scope, key, req_hash, status_code, response, resource_id)
    if row is None:
        raise Duplicate()


async def complete(conn: asyncpg.Connection, scope: str, key: str, status_code: int, response: dict,
                   resource_id: Optional[str] = None) -> None:
    await conn.execute(
        """UPDATE idempotency_keys SET status_code=$3, response=$4, resource_id=COALESCE($5, resource_id),
                  completed_at=now() WHERE scope=$1 AND key=$2 AND status_code IS NULL""",
        scope, key, status_code, response, resource_id)


async def lookup(pool: asyncpg.Pool, scope: str, key: str) -> Optional[asyncpg.Record]:
    return await pool.fetchrow("SELECT * FROM idempotency_keys WHERE scope=$1 AND key=$2", scope, key)


async def wait_for_result(pool: asyncpg.Pool, scope: str, key: str, req_hash: str, timeout_s: float,
                          derive: Optional[Callable[[], Awaitable[Optional[tuple[int, dict]]]]] = None,
                          replay: bool = True) -> tuple[int, dict]:
    """Return the stored result for (scope, key), waiting while the first call is in flight."""
    if replay:
        metrics.inc("idempotent_replays")
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    delay = 0.02
    while True:
        row = await lookup(pool, scope, key)
        if row is not None:
            if row["request_hash"] != req_hash:
                raise IdempotencyKeyReused("this Idempotency-Key was used with a different request body")
            if row["status_code"] is not None:
                return row["status_code"], row["response"]
            if derive is not None:  # owner may be dead: derive from persisted saga state
                derived = await derive()
                if derived is not None:
                    async with pool.acquire() as conn:
                        await complete(conn, scope, key, derived[0], derived[1])
                    continue
        if loop.time() > deadline:
            raise StillProcessing("original request is still running; retry with the same key", retry_after_s=1)
        await asyncio.sleep(delay)
        delay = min(delay * 1.5, 0.25)
