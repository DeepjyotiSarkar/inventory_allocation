"""Hot-SKU benchmark (Level 3): does sharding one (sku, node) stock cell into K rows raise throughput?

Two measurements:
  db    pgbench drives the exact hold statement the engine uses (row lock -> UPDATE) with a
        configurable in-transaction delay that stands in for the app round-trips made while the
        row lock is held (UPDATE + INSERT hold line + idempotency write + COMMIT ≈ 4 RTTs).
        This isolates lock contention, which is what sharding addresses.
  http  end-to-end POST /reservations against the running replicas (includes Python/HTTP cost).

  python -m bench.hot_sku db   --dsn postgresql://postgres:postgres@localhost:5432/inventory
  python -m bench.hot_sku http --targets http://localhost:8001 http://localhost:8002
"""
from __future__ import annotations

import argparse
import asyncio
import os
import re
import subprocess
import tempfile
import time
import uuid

import asyncpg
import httpx

from app.db import migrate
from app.seed import apply, hot_sku

HOLD_SQL = """BEGIN;
SELECT shard FROM stock_shard WHERE sku='HOT-1' AND node_id='W1' AND cap - reserved - sold > 0
 ORDER BY random() LIMIT 1 FOR UPDATE \\gset
UPDATE stock_shard SET reserved = reserved + 1 WHERE sku='HOT-1' AND node_id='W1' AND shard = :shard;
\\sleep {delay_us} us
COMMIT;
"""


async def _reset(dsn: str, shards: int) -> None:
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    await migrate(pool)
    async with pool.acquire() as conn:
        await apply(conn, hot_sku(10_000_000), shards_by_sku={"HOT-1": shards})
    await pool.close()


def bench_db(dsn: str, shard_counts: list[int], clients: int, seconds: int, delay_us: int) -> list[dict]:
    rows = []
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as f:
        f.write(HOLD_SQL.format(delay_us=delay_us))
        script = f.name
    for k in shard_counts:
        asyncio.run(_reset(dsn, k))
        out = subprocess.run(["pgbench", "-n", "-f", script, "-c", str(clients), "-j", str(min(clients, 8)),
                              "-T", str(seconds), dsn], capture_output=True, text=True, env=os.environ)
        tps = float(re.search(r"tps = ([\d.]+)", out.stdout).group(1))
        lat = float(re.search(r"latency average = ([\d.]+) ms", out.stdout).group(1))
        rows.append({"shards": k, "tps": round(tps), "avg_latency_ms": lat})
        print(f"K={k:>2}  {tps:8.0f} holds/s   avg latency {lat:7.2f} ms")
    os.unlink(script)
    base = rows[0]["tps"]
    for r in rows:
        r["speedup_vs_K1"] = round(r["tps"] / base, 2)
    return rows


async def bench_http(targets: list[str], shard_counts: list[int], n: int, concurrency: int) -> list[dict]:
    rows = []
    async with httpx.AsyncClient(timeout=60, limits=httpx.Limits(max_connections=concurrency + 10)) as c:
        for k in shard_counts:
            await c.post(f"{targets[0]}/admin/reset", json={"scenario": "hot_sku", "shards_by_sku": {"HOT-1": k}},
                         headers={"Idempotency-Key": str(uuid.uuid4())})
            sem = asyncio.Semaphore(concurrency)
            lat: list[float] = []

            async def one(i):
                async with sem:
                    t, k = time.perf_counter(), str(uuid.uuid4())
                    for attempt in range(5):  # same key -> retrying is safe (idempotent)
                        try:
                            r = await c.post(f"{targets[(i + attempt) % len(targets)]}/reservations",
                                             json={"lines": [{"sku": "HOT-1", "qty": 1}]},
                                             headers={"Idempotency-Key": k})
                            break
                        except httpx.TransportError:
                            await asyncio.sleep(0.05)
                    lat.append((time.perf_counter() - t) * 1000)
                    assert r.status_code == 201, r.text
            t0 = time.perf_counter()
            await asyncio.gather(*(one(i) for i in range(n)))
            el = time.perf_counter() - t0
            lat.sort()
            rows.append({"shards": k, "rps": round(n / el), "p50_ms": round(lat[len(lat) // 2], 1),
                         "p99_ms": round(lat[int(len(lat) * 0.99)], 1)})
            print(f"K={k:>2}  {n / el:7.0f} reservations/s   p50 {rows[-1]['p50_ms']} ms  p99 {rows[-1]['p99_ms']} ms")
    return rows


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["db", "http"])
    ap.add_argument("--dsn", default=os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/inventory"))
    ap.add_argument("--targets", nargs="+", default=["http://localhost:8001", "http://localhost:8002"])
    ap.add_argument("--shards", nargs="+", type=int, default=[1, 2, 4, 8, 16])
    ap.add_argument("--clients", type=int, default=64)
    ap.add_argument("--seconds", type=int, default=10)
    ap.add_argument("--hold-delay-us", type=int, default=2000, help="in-transaction time while the row lock is held")
    ap.add_argument("-n", type=int, default=2000)
    ap.add_argument("--concurrency", type=int, default=200)
    a = ap.parse_args()
    if a.mode == "db":
        bench_db(a.dsn, a.shards, a.clients, a.seconds, a.hold_delay_us)
    else:
        asyncio.run(bench_http(a.targets, a.shards, a.n, a.concurrency))


if __name__ == "__main__":
    main()
