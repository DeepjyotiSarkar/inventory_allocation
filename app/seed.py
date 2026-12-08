"""Scenario data: nodes, SKUs and stock. Used by `python -m app.seed` and POST /admin/reset."""
from __future__ import annotations

import asyncio
import math
import random

import asyncpg

from .config import settings
from .db import create_pool, migrate
from .geo import EARTH_RADIUS_KM, offset_north

CENTER = (12.9716, 77.5946)  # Bengaluru; ship-to default


def _offset(lat: float, lon: float, km_north: float, km_east: float) -> tuple[float, float]:
    dlat = math.degrees(km_north / EARTH_RADIUS_KM)
    dlon = math.degrees(km_east / (EARTH_RADIUS_KM * math.cos(math.radians(lat))))
    return round(lat + dlat, 6), round(lon + dlon, 6)


def flash_sale(seed: int = 42, n_skus: int = 50, n_warehouses: int = 5, n_stores: int = 200) -> dict:
    """5 warehouses + 200 store backrooms, 50 scarce SKUs with ~1,200 units in total.
    Stores keep 1 unit of safety stock (for walk-in customers) that online orders cannot use."""
    rng = random.Random(seed)
    nodes = []
    for i in range(n_warehouses):
        ang, r = 2 * math.pi * i / n_warehouses + rng.uniform(-0.3, 0.3), rng.uniform(20, 45)
        lat, lon = _offset(*CENTER, r * math.sin(ang), r * math.cos(ang))
        nodes.append({"node_id": f"W{i + 1}", "kind": "WAREHOUSE", "lat": lat, "lon": lon})
    for i in range(n_stores):
        ang, r = rng.uniform(0, 2 * math.pi), 30 * math.sqrt(rng.random())
        lat, lon = _offset(*CENTER, r * math.sin(ang), r * math.cos(ang))
        nodes.append({"node_id": f"S{i + 1:03d}", "kind": "STORE", "lat": lat, "lon": lon})
    warehouses = [n["node_id"] for n in nodes if n["kind"] == "WAREHOUSE"]
    stores = [n["node_id"] for n in nodes if n["kind"] == "STORE"]
    skus, stock = [], []
    for k in range(n_skus):
        sku = f"SKU-{k + 1:03d}"
        skus.append({"sku": sku, "price_minor": rng.randrange(999, 4999) * 100})
        for w in rng.sample(warehouses, 2):
            stock.append({"sku": sku, "node_id": w, "total": rng.randint(5, 9), "safety": 0})
        for s in rng.sample(stores, 5):
            stock.append({"sku": sku, "node_id": s, "total": rng.randint(1, 3), "safety": 1})
    return {"nodes": nodes, "skus": skus, "stock": stock}


def hot_sku(units: int = 100_000) -> dict:
    lat, lon = _offset(*CENTER, 10, 0)
    return {"nodes": [{"node_id": "W1", "kind": "WAREHOUSE", "lat": lat, "lon": lon}],
            "skus": [{"sku": "HOT-1", "price_minor": 199900}],
            "stock": [{"sku": "HOT-1", "node_id": "W1", "total": units, "safety": 0}]}


def node_at_km(node_id: str, km: float, kind: str = "WAREHOUSE") -> dict:
    """A node exactly `km` north of the default ship-to point (for exact-distance fixtures)."""
    return {"node_id": node_id, "kind": kind, "lat": offset_north(CENTER[0], km), "lon": CENTER[1]}


SCENARIOS = {"flash_sale": flash_sale, "hot_sku": hot_sku}


def split(n: int, k: int) -> list[int]:
    """Floor-split n into k parts; using the same split for total and safety keeps every shard's
    online capacity non-negative and sums to exactly max(total - safety, 0)."""
    return [n // k + (1 if i < n % k else 0) for i in range(k)]


async def apply(conn: asyncpg.Connection, data: dict, shards: int = 1, shards_by_sku: dict | None = None) -> dict:
    shards_by_sku = shards_by_sku or {}
    await conn.execute("""TRUNCATE order_events, allocation_lines, reservation_lines, orders, reservations,
                                   idempotency_keys, stock_shard, skus, nodes""")
    await conn.executemany("INSERT INTO nodes (node_id, kind, lat, lon) VALUES ($1,$2,$3,$4)",
                           [(n["node_id"], n["kind"], n["lat"], n["lon"]) for n in data["nodes"]])
    await conn.executemany("INSERT INTO skus (sku, price_minor) VALUES ($1,$2)",
                           [(s["sku"], s["price_minor"]) for s in data["skus"]])
    rows = []
    for st in data["stock"]:
        k = max(1, int(shards_by_sku.get(st["sku"], shards)))
        for i, (t, s) in enumerate(zip(split(st["total"], k), split(st.get("safety", 0), k))):
            rows.append((st["sku"], st["node_id"], i, t, s))
    await conn.executemany("INSERT INTO stock_shard (sku, node_id, shard, total, safety) VALUES ($1,$2,$3,$4,$5)", rows)
    total = sum(s["total"] for s in data["stock"])
    online = sum(max(s["total"] - s.get("safety", 0), 0) for s in data["stock"])
    return {"nodes": len(data["nodes"]), "skus": len(data["skus"]), "stock_cells": len(data["stock"]),
            "shard_rows": len(rows), "total_units": total, "online_sellable_units": online}


async def main() -> None:
    pool = await create_pool(settings.database_url, 1, 2)
    await migrate(pool)
    async with pool.acquire() as conn:
        if await conn.fetchval("SELECT count(*) FROM skus") == 0:
            print("seeded:", await apply(conn, flash_sale()))
        else:
            print("database already seeded; leaving it as is")
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
