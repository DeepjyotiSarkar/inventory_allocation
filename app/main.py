"""HTTP API (FastAPI). One process = one replica; run two behind nginx."""
from __future__ import annotations

import asyncio
import logging
import random
import uuid
from contextlib import asynccontextmanager
from typing import Optional

import asyncpg
from pathlib import Path

from fastapi import FastAPI, Header, Query, Request
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, model_validator

from . import allocator, idempotency as idem, inventory, seed
from .config import settings
from .db import create_pool, migrate, with_retries
from .errors import DomainError, IdempotencyKeyMissing, NotFound
from .metrics import metrics
from .payments import make_client
from .saga import DEFAULT_SHIP_TO, SagaEngine, order_view

logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{settings.replica_id}] %(name)s %(levelname)s %(message)s")
log = logging.getLogger("api")


# ------------------------------------------------------------------ models
class Line(BaseModel):
    sku: str = Field(min_length=1, max_length=64)
    qty: int = Field(ge=1, le=100)


class Point(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)


class ReservationIn(BaseModel):
    lines: list[Line] = Field(min_length=1, max_length=50)
    ship_to: Point = Field(default_factory=lambda: Point(**DEFAULT_SHIP_TO))


class CheckoutIn(BaseModel):
    reservation_id: Optional[uuid.UUID] = None
    lines: Optional[list[Line]] = Field(default=None, min_length=1, max_length=50)
    ship_to: Optional[Point] = None
    payment_token: str = Field(default="tok_random", max_length=64)

    @model_validator(mode="after")
    def one_source(self):
        if (self.reservation_id is None) == (self.lines is None):
            raise ValueError("provide exactly one of reservation_id or lines")
        return self


class ResetIn(BaseModel):
    scenario: str = "flash_sale"
    seed: int = 42
    shards: int = Field(default=1, ge=1, le=64)
    shards_by_sku: dict[str, int] = Field(default_factory=dict)
    data: Optional[dict] = None  # custom {"nodes":[...], "skus":[...], "stock":[...]}


# ------------------------------------------------------------------ lifecycle
async def _loop(name: str, interval: float, fn) -> None:
    while True:
        try:
            await fn()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("%s loop error", name)
            metrics.inc(f"{name}_errors")
        await asyncio.sleep(interval * random.uniform(0.8, 1.2))


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = await create_pool(settings.database_url, settings.pool_min, settings.pool_max)
    await migrate(pool)
    payments = make_client()
    app.state.pool, app.state.payments = pool, payments
    app.state.saga = SagaEngine(pool, payments, settings.replica_id)
    tasks = []
    if settings.workers_enabled:
        tasks = [asyncio.create_task(_loop("expiry_sweeper", settings.sweep_interval_s, app.state.saga.sweep_expired_once)),
                 asyncio.create_task(_loop("saga_recovery", settings.recovery_interval_s, app.state.saga.recover_once))]
    log.info("replica %s up (workers=%s, ttl=%ss, lease=%ss)", settings.replica_id, settings.workers_enabled,
             settings.hold_ttl_s, settings.lease_s)
    yield
    for t in tasks:
        t.cancel()
    await payments.close()
    await pool.close()


app = FastAPI(title="Omnichannel inventory reservation & allocation", version="1.0.0", lifespan=lifespan)
# Operator dashboard: one static page that only calls the public API below (no extra backend logic).
app.mount("/ui", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="ui")


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse("/ui/")


@app.exception_handler(DomainError)
async def _domain_error(_: Request, exc: DomainError):
    headers = {"Retry-After": "1"} if exc.status == 409 and exc.code == "REQUEST_STILL_PROCESSING" else None
    return JSONResponse(exc.body(), status_code=exc.status, headers=headers)


@app.exception_handler(asyncpg.exceptions.CheckViolationError)
async def _guard(_: Request, exc):  # the DB refused an oversell: should be unreachable, so make it loud
    metrics.inc("invariant_guard_tripped")
    log.error("CHECK constraint refused a write: %s", exc)
    return JSONResponse({"error": "INVARIANT_GUARD", "message": str(exc)}, status_code=500)


@app.middleware("http")
async def _headers(request: Request, call_next):
    resp = await call_next(request)
    resp.headers["X-Replica"] = settings.replica_id
    return resp


def _key(k: Optional[str]) -> str:
    if not k or len(k) > 200:
        raise IdempotencyKeyMissing("every write needs an Idempotency-Key header (1-200 chars)")
    return k


def _pool() -> asyncpg.Pool:
    return app.state.pool


# ------------------------------------------------------------------ writes
@app.post("/reservations", status_code=201)
async def create_reservation(body: ReservationIn, idempotency_key: Optional[str] = Header(None)):
    key, scope = _key(idempotency_key), "POST /reservations"
    payload = body.model_dump(mode="json")
    h = idem.request_hash(payload)
    if await idem.lookup(_pool(), scope, key):
        code, resp = await idem.wait_for_result(_pool(), scope, key, h, settings.replay_wait_s)
        return JSONResponse(resp, status_code=code)

    async def before(conn):
        await idem.claim(conn, scope, key, h)

    async def in_txn(conn, result):
        await idem.complete(conn, scope, key, 201, result, result["reservation_id"])

    async def out_of_stock(err):
        try:
            async with _pool().acquire() as conn, conn.transaction():
                await idem.claim(conn, scope, key, h, 409, err.body())
        except idem.Duplicate:
            return await idem.wait_for_result(_pool(), scope, key, h, settings.replay_wait_s)
        return 409, err.body()

    try:
        res = await inventory.create_reservation(_pool(), lines=payload["lines"], lat=body.ship_to.lat,
                                                 lon=body.ship_to.lon, before=before, in_txn=in_txn,
                                                 on_out_of_stock=out_of_stock)
        code, resp = (201, res) if isinstance(res, dict) else res
    except idem.Duplicate:
        code, resp = await idem.wait_for_result(_pool(), scope, key, h, settings.replay_wait_s)
    return JSONResponse(resp, status_code=code)


@app.delete("/reservations/{reservation_id}")
async def release_reservation(reservation_id: uuid.UUID, idempotency_key: Optional[str] = Header(None)):
    key, scope = _key(idempotency_key), "DELETE /reservations"
    h = idem.request_hash({"reservation_id": str(reservation_id)})

    async def run(_a):
        async with _pool().acquire() as conn, conn.transaction():
            await idem.claim(conn, scope, key, h)
            ok = await conn.fetchval("""UPDATE reservations SET status='RELEASED', closed_at=now()
                                         WHERE reservation_id=$1 AND status='ACTIVE' RETURNING 1""", reservation_id)
            if ok:
                units = await inventory.release_holds(conn, reservation_id)
                code, resp = 200, {"reservation_id": str(reservation_id), "status": "RELEASED", "units_released": units}
            else:
                st = await conn.fetchval("SELECT status FROM reservations WHERE reservation_id=$1", reservation_id)
                code, resp = (404, {"error": "NOT_FOUND"}) if st is None else \
                    (409, {"error": "RESERVATION_NOT_ACTIVE", "status": st})
            await idem.complete(conn, scope, key, code, resp, str(reservation_id))
            return code, resp
    try:
        code, resp = await with_retries(run)
    except idem.Duplicate:
        code, resp = await idem.wait_for_result(_pool(), scope, key, h, settings.replay_wait_s)
    return JSONResponse(resp, status_code=code)


@app.post("/checkout")
async def checkout(body: CheckoutIn, idempotency_key: Optional[str] = Header(None),
                   x_fault: Optional[str] = Header(None)):
    key = _key(idempotency_key)
    fault = x_fault if settings.fault_injection else None
    code, resp = await app.state.saga.checkout(key, body.model_dump(mode="json", exclude_none=True), fault)
    return JSONResponse(resp, status_code=code)


# ------------------------------------------------------------------ reads
@app.get("/reservations/{reservation_id}")
async def get_reservation(reservation_id: uuid.UUID):
    async with _pool().acquire() as conn:
        r = await conn.fetchrow("SELECT *, expires_at <= now() AS past_expiry FROM reservations WHERE reservation_id=$1",
                                reservation_id)
        if r is None:
            raise NotFound("reservation not found")
        lines = await conn.fetch("""SELECT node_id, sku, SUM(qty)::int qty FROM reservation_lines WHERE reservation_id=$1
                                     GROUP BY node_id, sku ORDER BY node_id, sku""", reservation_id)
    return {"reservation_id": str(r["reservation_id"]), "status": r["status"], "expires_at": r["expires_at"].isoformat(),
            "past_expiry": r["past_expiry"], "order_id": str(r["order_id"]) if r["order_id"] else None,
            "holds": [dict(x) for x in lines], "plan": r["plan"]}


@app.get("/orders/{order_id}")
async def get_order(order_id: uuid.UUID):
    async with _pool().acquire() as conn:
        view = await order_view(conn, order_id)
    if view is None:
        raise NotFound("order not found")
    return view


@app.get("/orders/{order_id}/events")
async def get_order_events(order_id: uuid.UUID):
    rows = await _pool().fetch("""SELECT seq, type, from_state, to_state, payload, replica, created_at
                                    FROM order_events WHERE order_id=$1 ORDER BY seq""", order_id)
    return {"order_id": str(order_id),
            "events": [{**dict(r), "created_at": r["created_at"].isoformat()} for r in rows]}


@app.get("/orders/{order_id}/explain")
async def explain_order(order_id: uuid.UUID):
    """Level 3: why each fulfilment node was chosen (search stats, greedy comparison, rejections)."""
    async with _pool().acquire() as conn:
        o = await conn.fetchrow("SELECT state, explain, reservation_id FROM orders WHERE order_id=$1", order_id)
        if o is None:
            raise NotFound("order not found")
        placement = await conn.fetchval("SELECT plan FROM reservations WHERE reservation_id=$1", o["reservation_id"]) \
            if o["reservation_id"] else None
    return {"order_id": str(order_id), "state": o["state"], "at_placement": placement, "at_allocation": o["explain"]}


@app.get("/allocation/preview")
async def allocation_preview(sku: list[str] = Query(..., description="SKU:QTY, repeatable"),
                             lat: float = DEFAULT_SHIP_TO["lat"], lon: float = DEFAULT_SHIP_TO["lon"]):
    demand = inventory.merge_lines([{"sku": s.split(":")[0], "qty": int(s.split(":")[1]) if ":" in s else 1} for s in sku])
    async with _pool().acquire() as conn:
        await inventory.validate_skus(conn, demand)
        best, stats, stock, dist = await inventory.plan(conn, demand, lat, lon)
        safety = await inventory.safety_excluded(conn, list(demand))
    return allocator.explain(demand, stock, dist, best, stats, safety_note=safety)


@app.get("/stock/{sku}")
async def stock(sku: str):
    rows = await _pool().fetch(
        """SELECT node_id, SUM(total)::int total, SUM(safety)::int safety, SUM(reserved)::int reserved,
                  SUM(sold)::int sold, SUM(cap - reserved - sold)::int online_free, count(*)::int shards
             FROM stock_shard WHERE sku=$1 GROUP BY node_id ORDER BY node_id""", sku)
    if not rows:
        raise NotFound("unknown sku")
    nodes = [{**dict(r), "available": r["total"] - r["reserved"] - r["sold"]} for r in rows]
    agg = {k: sum(n[k] for n in nodes) for k in ("total", "safety", "reserved", "sold", "available", "online_free")}
    return {"sku": sku, "totals": agg, "nodes": nodes}


@app.get("/catalog")
async def catalog():
    """SKUs with price and live online-sellable units (feeds the dashboard's pickers)."""
    rows = await _pool().fetch(
        """SELECT k.sku, k.price_minor, COALESCE(SUM(s.cap - s.reserved - s.sold), 0)::int AS online_free,
                  COALESCE(SUM(s.sold), 0)::int AS sold, COUNT(DISTINCT s.node_id)::int AS nodes
             FROM skus k LEFT JOIN stock_shard s USING (sku) GROUP BY k.sku, k.price_minor ORDER BY k.sku""")
    return {"skus": [dict(r) for r in rows]}


@app.get("/health")
async def health():
    await _pool().fetchval("SELECT 1")
    return {"status": "ok", "replica": settings.replica_id}


@app.get("/metrics")
async def get_metrics():
    return {"replica": settings.replica_id, **metrics.snapshot()}


# ------------------------------------------------------------------ admin / harness support
INVARIANT_SQL = """
WITH holds AS (
    SELECT l.sku, l.node_id, l.shard, SUM(l.qty)::int q FROM reservation_lines l
      JOIN reservations r USING (reservation_id) WHERE r.status IN ('ACTIVE','CONFIRMED') GROUP BY 1,2,3),
sold AS (SELECT sku, node_id, shard, SUM(qty)::int q FROM allocation_lines GROUP BY 1,2,3)
SELECT s.sku, s.node_id, s.shard, s.total, s.safety, s.reserved, s.sold,
       COALESCE(h.q, 0) AS ledger_holds, COALESCE(a.q, 0) AS ledger_sold
  FROM stock_shard s
  LEFT JOIN holds h USING (sku, node_id, shard)
  LEFT JOIN sold a USING (sku, node_id, shard)
 WHERE s.reserved <> COALESCE(h.q, 0) OR s.sold <> COALESCE(a.q, 0)
    OR s.reserved + s.sold > GREATEST(s.total - s.safety, 0) OR s.reserved < 0 OR s.sold < 0
"""


@app.get("/admin/invariants")
async def invariants():
    """Checked in one REPEATABLE READ snapshot: counters vs. ledgers, safety stock, order consistency."""
    async with _pool().acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
        bad_cells = await conn.fetch(INVARIANT_SQL)
        bad_orders = await conn.fetch("""
            SELECT o.order_id, o.state, o.payment_status FROM orders o
             WHERE (o.state = 'CONFIRMED' AND (o.payment_status <> 'CHARGED'
                    OR NOT EXISTS (SELECT 1 FROM allocation_lines a WHERE a.order_id = o.order_id)))
                OR (o.state IN ('OUT_OF_STOCK','RESERVATION_EXPIRED','RESERVATION_NOT_ACTIVE','PAYMENT_DECLINED',
                                'PAYMENT_FAILED','FAILED_REFUNDED')
                    AND (EXISTS (SELECT 1 FROM allocation_lines a WHERE a.order_id = o.order_id)
                         OR o.payment_status = 'CHARGED'))
             LIMIT 50""")
        alloc_mismatch = await conn.fetch("""
            SELECT o.order_id FROM orders o JOIN reservations r ON r.reservation_id = o.reservation_id
             WHERE o.state = 'CONFIRMED' AND
                   (SELECT COALESCE(SUM(qty),0) FROM allocation_lines a WHERE a.order_id=o.order_id) <>
                   (SELECT COALESCE(SUM(qty),0) FROM reservation_lines l WHERE l.reservation_id=r.reservation_id)
             LIMIT 50""")
        totals = await conn.fetchrow("""SELECT SUM(total)::int total, SUM(reserved)::int reserved, SUM(sold)::int sold,
                                               SUM(total-reserved-sold)::int available FROM stock_shard""")
        by_state = await conn.fetch("SELECT state, count(*)::int n FROM orders GROUP BY state ORDER BY state")
        confirmed_money = await conn.fetchval(
            "SELECT COALESCE(SUM(amount_minor),0)::bigint FROM orders WHERE state='CONFIRMED'")
        res_status = await conn.fetch("SELECT status, count(*)::int n FROM reservations GROUP BY status ORDER BY status")
        open_sagas = await conn.fetchval("SELECT count(*) FROM orders WHERE state = ANY($1::text[])",
                                         ["PENDING", "RESERVED", "PAYMENT_PENDING", "PAYMENT_UNKNOWN", "PAID",
                                          "ALLOCATED", "COMPENSATING"])
    ok = not bad_cells and not bad_orders and not alloc_mismatch
    return {"ok": ok,
            "rule": "per (sku,node,shard): sold+reserved+available=total, reserved==live hold ledger, "
                    "sold==allocation ledger, reserved+sold<=total-safety",
            "totals": dict(totals), "orders_by_state": {r["state"]: r["n"] for r in by_state},
            "reservations_by_status": {r["status"]: r["n"] for r in res_status},
            "open_sagas": open_sagas, "confirmed_revenue_minor": confirmed_money,
            "violations": {"stock_cells": [dict(r) for r in bad_cells],
                           "orders": [{**dict(r), "order_id": str(r["order_id"])} for r in bad_orders],
                           "allocation_vs_reservation": [str(r["order_id"]) for r in alloc_mismatch]}}


@app.get("/admin/orders")
async def list_orders(state: Optional[str] = None, limit: int = Query(1000, le=20000)):
    rows = await _pool().fetch("""SELECT order_id, idempotency_key, state, payment_status, amount_minor
                                    FROM orders WHERE ($1::text IS NULL OR state=$1) ORDER BY created_at LIMIT $2""",
                               state, limit)
    return {"orders": [{**dict(r), "order_id": str(r["order_id"])} for r in rows]}


@app.post("/admin/reset")
async def reset(body: ResetIn, idempotency_key: Optional[str] = Header(None)):
    if not settings.admin_enabled:
        raise NotFound()
    key = _key(idempotency_key)
    if body.data:
        data = body.data
    elif body.scenario == "flash_sale":
        data = seed.flash_sale(seed=body.seed)
    elif body.scenario == "hot_sku":
        data = seed.hot_sku()
    else:
        raise DomainError(f"unknown scenario {body.scenario}")
    async with _pool().acquire() as conn, conn.transaction():
        summary = await seed.apply(conn, data, body.shards, body.shards_by_sku)
        await idem.claim(conn, "POST /admin/reset", key, idem.request_hash(body.model_dump()), 200, summary)
    metrics.reset()
    return summary
