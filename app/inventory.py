"""Stock holds, releases and consumption — the zero-oversell core.

Concurrency model (no global lock):
  * The unit of locking is one physical stock row (sku, node, shard). Two checkouts only
    contend if they want the same SKU at the same node (and, for hot SKUs, the same shard).
  * Every write is a row-locked read-modify-write inside one Postgres transaction, and the
    table carries CHECK (reserved + sold <= total - safety), so oversell is impossible even
    if application logic were wrong — the transaction would abort instead.
  * Lock-ordering discipline to avoid deadlocks:
      - "must succeed" paths (release, consume, final reserve attempt) wait for locks and
        always acquire them in global (sku, node_id, shard) order;
      - "opportunistic" paths (early reserve attempts, re-optimisation) use SKIP LOCKED /
        NOWAIT and never wait, so they cannot be part of a wait-for cycle.
    Remaining deadlocks (theoretically possible across mixed paths) are retried by
    db.with_retries.
"""
from __future__ import annotations

import random
import uuid
from typing import Optional

import asyncpg

from . import allocator
from .config import settings
from .db import with_retries
from .errors import Contention, OutOfStock, UnknownSku
from .geo import haversine_km
from .metrics import metrics


# ---------------------------------------------------------------- read side

async def free_online(conn: asyncpg.Connection, skus: list[str]) -> allocator.Stock:
    """Snapshot of online-sellable units per node (cap already excludes safety stock)."""
    rows = await conn.fetch(
        """SELECT node_id, sku, SUM(cap - reserved - sold)::int AS free
             FROM stock_shard WHERE sku = ANY($1::text[])
            GROUP BY node_id, sku HAVING SUM(cap - reserved - sold) > 0""", skus)
    out: allocator.Stock = {}
    for r in rows:
        out.setdefault(r["node_id"], {})[r["sku"]] = r["free"]
    return out


async def safety_excluded(conn: asyncpg.Connection, skus: list[str]) -> dict:
    rows = await conn.fetch(
        """SELECT node_id, sku, SUM(LEAST(safety, total))::int AS s FROM stock_shard
            WHERE sku = ANY($1::text[]) AND safety > 0 GROUP BY node_id, sku""", skus)
    return {f"{r['node_id']}/{r['sku']}": r["s"] for r in rows}


async def node_distances(conn: asyncpg.Connection, nodes, lat: float, lon: float) -> allocator.Dist:
    rows = await conn.fetch("SELECT node_id, lat, lon FROM nodes WHERE node_id = ANY($1::text[])", list(nodes))
    return {r["node_id"]: haversine_km(lat, lon, r["lat"], r["lon"]) for r in rows}


async def validate_skus(conn: asyncpg.Connection, demand: dict[str, int]) -> dict[str, int]:
    rows = await conn.fetch("SELECT sku, price_minor FROM skus WHERE sku = ANY($1::text[])", list(demand))
    prices = {r["sku"]: r["price_minor"] for r in rows}
    missing = sorted(set(demand) - set(prices))
    if missing:
        raise UnknownSku(f"unknown sku(s): {', '.join(missing)}", skus=missing)
    return prices


def merge_lines(lines: list[dict]) -> dict[str, int]:
    demand: dict[str, int] = {}
    for ln in lines:
        demand[ln["sku"]] = demand.get(ln["sku"], 0) + int(ln["qty"])
    return demand


async def plan(conn: asyncpg.Connection, demand: dict[str, int], lat: float, lon: float,
               extra: Optional[allocator.Stock] = None):
    stock = await free_online(conn, list(demand))
    for node, skus in (extra or {}).items():  # e.g. the order's own holds during re-optimisation
        for s, q in skus.items():
            stock.setdefault(node, {})[s] = stock.get(node, {}).get(s, 0) + q
    dist = await node_distances(conn, stock.keys(), lat, lon)
    best, stats = allocator.optimise(demand, stock, dist, max_expansions=settings.alloc_max_expansions,
                                     time_budget_ms=settings.alloc_time_budget_ms)
    metrics.observe("allocation_search_ms", stats.elapsed_ms)
    if not stats.proven_optimal:
        metrics.inc("allocation_search_budget_hit")
    return best, stats, stock, dist


# ---------------------------------------------------------------- write side

async def _hold_at_node(conn, reservation_id: uuid.UUID, sku: str, node: str, qty: int, wait: bool) -> bool:
    """Hold `qty` units of sku at node, spreading over shards. One shard row is locked at a time
    (LIMIT 1) so a hot SKU's other shards stay free for concurrent shoppers."""
    remaining, taken = qty, []
    offset = random.randrange(64)
    while remaining > 0:
        if wait:   # deterministic global order -> safe to block
            row = await conn.fetchrow(
                """SELECT shard, cap - reserved - sold AS free FROM stock_shard
                    WHERE sku=$1 AND node_id=$2 AND cap - reserved - sold > 0 AND shard <> ALL($3::smallint[])
                    ORDER BY shard LIMIT 1 FOR UPDATE""", sku, node, taken)
        else:      # opportunistic: rotate start shard, never wait on a locked row
            row = await conn.fetchrow(
                """SELECT shard, cap - reserved - sold AS free FROM stock_shard
                    WHERE sku=$1 AND node_id=$2 AND cap - reserved - sold > 0 AND shard <> ALL($3::smallint[])
                    ORDER BY (shard + $4) % 64 LIMIT 1 FOR UPDATE SKIP LOCKED""", sku, node, taken, offset)
        if row is None:
            return False
        take = min(row["free"], remaining)
        await conn.execute("UPDATE stock_shard SET reserved = reserved + $4 WHERE sku=$1 AND node_id=$2 AND shard=$3",
                           sku, node, row["shard"], take)
        await conn.execute(
            """INSERT INTO reservation_lines (reservation_id, sku, node_id, shard, qty) VALUES ($1,$2,$3,$4,$5)
               ON CONFLICT (reservation_id, sku, node_id, shard) DO UPDATE SET qty = reservation_lines.qty + EXCLUDED.qty""",
            reservation_id, sku, node, row["shard"], take)
        taken.append(row["shard"])
        remaining -= take
    return True


async def place_holds(conn, reservation_id: uuid.UUID, best: allocator.Plan, wait: bool) -> None:
    pairs = sorted((sku, node, q) for node, skus in best.assignment.items() for sku, q in skus.items())
    for sku, node, q in pairs:  # global (sku, node) order
        if not await _hold_at_node(conn, reservation_id, sku, node, q, wait):
            raise Contention(f"{sku}@{node}")


async def create_reservation(pool: asyncpg.Pool, *, lines: list[dict], lat: float, lon: float,
                             status: str = "ACTIVE", order_id: Optional[uuid.UUID] = None,
                             before=None, in_txn=None, on_out_of_stock=None) -> dict:
    """Plan + hold atomically. Retries on contention: SKIP LOCKED attempts first, then blocking
    attempts in global lock order. `before(conn)` runs first in the transaction (claims the
    idempotency key, so a concurrent duplicate blocks right there); `in_txn(conn, result)` runs
    last (writes the idempotent response or advances the saga atomically with the holds)."""
    demand = merge_lines(lines)
    reservation_id = uuid.uuid4()

    async def attempt(i: int):
        wait = i >= settings.reserve_skip_locked_attempts
        async with pool.acquire() as conn:
            async with conn.transaction():
                if before:
                    await before(conn)
                prices = await validate_skus(conn, demand)
                best, stats, stock, dist = await plan(conn, demand, lat, lon)
                if best is None:
                    raise OutOfStock("insufficient online stock", skus=sorted(demand))
                await conn.execute(
                    """INSERT INTO reservations (reservation_id, status, ship_lat, ship_lon, order_id, expires_at, plan)
                       VALUES ($1,$2,$3,$4,$5, now() + make_interval(secs => $6), $7)""",
                    reservation_id, status, lat, lon, order_id, settings.hold_ttl_s,
                    allocator.explain(demand, stock, dist, best, stats))
                await place_holds(conn, reservation_id, best, wait)
                exp = await conn.fetchval("SELECT expires_at FROM reservations WHERE reservation_id=$1", reservation_id)
                result = {
                    "reservation_id": str(reservation_id), "status": status,
                    "expires_at": exp.isoformat(),
                    "amount_minor": sum(prices[s] * q for s, q in demand.items()),
                    "plan": best.to_dict(dist),
                }
                if in_txn:
                    await in_txn(conn, result)
                return result

    last: Exception | None = None
    for i in range(settings.reserve_attempts):
        try:
            res = await with_retries(lambda _a: attempt(i))
            metrics.inc("reservations_placed")
            return res
        except Contention as exc:
            metrics.inc("reserve_contention_retries")
            last = exc
        except OutOfStock as exc:
            last = exc
            break
    metrics.inc("reservations_out_of_stock")
    err = last if isinstance(last, OutOfStock) else OutOfStock("stock taken concurrently", skus=sorted(demand))
    if on_out_of_stock:
        return await on_out_of_stock(err)
    raise err


async def _lock_lines_in_order(conn, table: str, id_col: str, the_id) -> list[asyncpg.Record]:
    lines = await conn.fetch(
        f"SELECT sku, node_id, shard, qty FROM {table} WHERE {id_col}=$1 ORDER BY sku, node_id, shard", the_id)
    for ln in lines:  # explicit ordered row locks before the batch update
        await conn.execute("SELECT 1 FROM stock_shard WHERE sku=$1 AND node_id=$2 AND shard=$3 FOR UPDATE",
                           ln["sku"], ln["node_id"], ln["shard"])
    return lines


async def release_holds(conn, reservation_id: uuid.UUID) -> int:
    """Return held units to available stock. Caller has already CAS-moved the reservation out of
    ACTIVE/CONFIRMED in the same transaction, which makes this run at most once."""
    lines = await _lock_lines_in_order(conn, "reservation_lines", "reservation_id", reservation_id)
    for ln in lines:
        await conn.execute("UPDATE stock_shard SET reserved = reserved - $4 WHERE sku=$1 AND node_id=$2 AND shard=$3",
                           ln["sku"], ln["node_id"], ln["shard"], ln["qty"])
    return sum(ln["qty"] for ln in lines)


async def consume_holds(conn, reservation_id: uuid.UUID, order_id: uuid.UUID) -> list[dict]:
    """Turn holds into sales (reserved -> sold) and record allocation lines."""
    lines = await _lock_lines_in_order(conn, "reservation_lines", "reservation_id", reservation_id)
    for ln in lines:
        await conn.execute(
            "UPDATE stock_shard SET reserved = reserved - $4, sold = sold + $4 WHERE sku=$1 AND node_id=$2 AND shard=$3",
            ln["sku"], ln["node_id"], ln["shard"], ln["qty"])
        await conn.execute("INSERT INTO allocation_lines (order_id, sku, node_id, shard, qty) VALUES ($1,$2,$3,$4,$5)",
                           order_id, ln["sku"], ln["node_id"], ln["shard"], ln["qty"])
    return [dict(ln) for ln in lines]


async def unallocate(conn, order_id: uuid.UUID) -> int:
    """Compensation for allocation: sold units go back to available, allocation lines removed."""
    lines = await _lock_lines_in_order(conn, "allocation_lines", "order_id", order_id)
    for ln in lines:
        await conn.execute("UPDATE stock_shard SET sold = sold - $4 WHERE sku=$1 AND node_id=$2 AND shard=$3",
                           ln["sku"], ln["node_id"], ln["shard"], ln["qty"])
    await conn.execute("DELETE FROM allocation_lines WHERE order_id=$1", order_id)
    return sum(ln["qty"] for ln in lines)


async def reoptimise_holds(conn, reservation_id: uuid.UUID, lat: float, lon: float) -> Optional[dict]:
    """At allocation time, stock may have moved since the cart was placed (others released or
    expired). Re-plan over (free stock + our own holds); if strictly better, move the holds.
    Runs inside a SAVEPOINT and only uses NOWAIT/SKIP LOCKED, so it can never block or deadlock:
    any interference just rolls back to the original (still valid) holds."""
    own = await conn.fetch("SELECT sku, node_id, shard, qty FROM reservation_lines WHERE reservation_id=$1",
                           reservation_id)
    held: allocator.Stock = {}
    for r in own:
        held.setdefault(r["node_id"], {})[r["sku"]] = held.get(r["node_id"], {}).get(r["sku"], 0) + r["qty"]
    demand: dict[str, int] = {}
    for node in held.values():
        for s, q in node.items():
            demand[s] = demand.get(s, 0) + q
    best, stats, stock, dist = await plan(conn, demand, lat, lon, extra=held)
    all_nodes = set(held) | set(best.assignment if best else {})
    dist.update(await node_distances(conn, all_nodes - set(dist), lat, lon))
    current = allocator.Plan(held, sum(dist[n] for n in held), "placement")
    report = {"placement": current.to_dict(dist), "reoptimised": False,
              "explain": allocator.explain(demand, stock, dist, best, stats)}
    if best is None or not allocator._better(best.cost, current.cost):
        return report
    try:
        async with conn.transaction():  # SAVEPOINT
            # 1) release the holds we no longer want (NOWAIT: abort instead of waiting)
            for r in sorted(own, key=lambda r: (r["sku"], r["node_id"], r["shard"])):
                await conn.execute("SELECT 1 FROM stock_shard WHERE sku=$1 AND node_id=$2 AND shard=$3 FOR UPDATE NOWAIT",
                                   r["sku"], r["node_id"], r["shard"])
                await conn.execute("UPDATE stock_shard SET reserved = reserved - $4 WHERE sku=$1 AND node_id=$2 AND shard=$3",
                                   r["sku"], r["node_id"], r["shard"], r["qty"])
            await conn.execute("DELETE FROM reservation_lines WHERE reservation_id=$1", reservation_id)
            # 2) take the better plan opportunistically
            await place_holds(conn, reservation_id, best, wait=False)
    except (Contention, asyncpg.exceptions.LockNotAvailableError):
        metrics.inc("reoptimise_aborted")
        report["reoptimise_aborted"] = True
        return report
    metrics.inc("reoptimise_applied")
    report["reoptimised"] = True
    report["final"] = best.to_dict(dist)
    return report
