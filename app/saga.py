"""Checkout saga: confirm reservation -> charge -> allocate -> confirm, with compensation.

Persistence: the `orders` row *is* the saga log. Every step is
    (1) a guarded state transition  UPDATE orders ... WHERE state=<expected> AND lease_epoch=<mine>
    (2) plus its event row (transactional outbox) and its inventory effect,
all in ONE Postgres transaction. A crash therefore leaves the saga exactly at the last committed
step; there is no "half a step" except the external payment call, which is bracketed by a
write-ahead PAYMENT_PENDING record and resolved by querying the provider.

Ownership: whoever holds an unexpired lease drives the saga. A replica killed with -9 stops
renewing; after lease_s any replica's recovery loop claims the order (lease_epoch += 1, a fencing
token). If the old owner was merely slow, its next guarded UPDATE matches 0 rows -> LeaseLost ->
it stops. So at most one replica can ever advance a given order.

State machine
    PENDING -> RESERVED -> PAYMENT_PENDING -> PAID -> ALLOCATED -> CONFIRMED
    PENDING -> OUT_OF_STOCK | RESERVATION_EXPIRED | RESERVATION_NOT_ACTIVE        (nothing to undo)
    PAYMENT_PENDING -> PAYMENT_UNKNOWN -> (reconcile) -> PAID | COMPENSATING
    any failure after RESERVED -> COMPENSATING(failure_state) -> PAYMENT_DECLINED | PAYMENT_FAILED | FAILED_REFUNDED
Compensation undoes exactly what was done, in reverse: un-allocate -> refund -> release holds.
"""
from __future__ import annotations

import asyncio
import logging
import os
import signal
import uuid
from dataclasses import dataclass
from typing import Optional

import asyncpg

from . import idempotency as idem
from . import inventory
from .config import settings
from .db import with_retries
from .errors import LeaseLost, UnknownSku
from .metrics import metrics
from .payments import ChargeResult, PaymentClient

log = logging.getLogger("saga")

TERMINAL = ("CONFIRMED", "OUT_OF_STOCK", "RESERVATION_EXPIRED", "RESERVATION_NOT_ACTIVE",
            "PAYMENT_DECLINED", "PAYMENT_FAILED", "FAILED_REFUNDED")
OPEN = ("PENDING", "RESERVED", "PAYMENT_PENDING", "PAYMENT_UNKNOWN", "PAID", "ALLOCATED", "COMPENSATING")
REPORTABLE = set(TERMINAL) | {"PAYMENT_UNKNOWN"}
HTTP_STATUS = {
    "CONFIRMED": 201, "PAYMENT_UNKNOWN": 202, "PAYMENT_DECLINED": 402, "PAYMENT_FAILED": 402,
    "OUT_OF_STOCK": 409, "RESERVATION_NOT_ACTIVE": 409, "RESERVATION_EXPIRED": 410, "FAILED_REFUNDED": 500,
}
SCOPE = "POST /checkout"
NOW = object()  # sentinel: set column to the database clock
_COLUMNS = {"reservation_id", "amount_minor", "payment_status", "payment_started_at", "failure_state",
            "error_code", "explain"}
DEFAULT_SHIP_TO = {"lat": 12.9716, "lon": 77.5946}


@dataclass
class Ctx:
    order_id: uuid.UUID
    epoch: int
    foreground: bool = True


def _kill_self(point: str) -> None:
    log.warning("FAULT INJECTION: kill -9 self at %s", point)
    if os.getpid() == 1:  # the kernel ignores SIGKILL sent by a namespace's PID 1 to itself
        os._exit(137)     # same effect: no cleanup, no finally blocks, connections dropped
    os.kill(os.getpid(), signal.SIGKILL)


async def order_view(conn, order_id: uuid.UUID) -> Optional[dict]:
    o = await conn.fetchrow("SELECT * FROM orders WHERE order_id=$1", order_id)
    if o is None:
        return None
    alloc = await conn.fetch(
        """SELECT a.node_id, a.sku, SUM(a.qty)::int AS qty FROM allocation_lines a WHERE a.order_id=$1
            GROUP BY a.node_id, a.sku ORDER BY a.node_id, a.sku""", order_id)
    ships: dict[str, list] = {}
    for r in alloc:
        ships.setdefault(r["node_id"], []).append({"sku": r["sku"], "qty": r["qty"]})
    return {
        "order_id": str(o["order_id"]), "state": o["state"], "error_code": o["error_code"],
        "payment_status": o["payment_status"], "amount_minor": o["amount_minor"],
        "reservation_id": str(o["reservation_id"]) if o["reservation_id"] else None,
        "shipment_count": len(ships),
        "shipments": [{"node": n, "lines": ls} for n, ls in ships.items()],
    }


class SagaEngine:
    def __init__(self, pool: asyncpg.Pool, payments: PaymentClient, replica_id: str) -> None:
        self.pool, self.payments, self.replica = pool, payments, replica_id

    # ------------------------------------------------------------ entry point
    async def checkout(self, key: str, body: dict, fault: Optional[str]) -> tuple[int, dict]:
        h = idem.request_hash(body)
        if await idem.lookup(self.pool, SCOPE, key):
            return await self._result(key, h, replay=True)

        if body.get("lines"):  # reject unknown SKUs synchronously, before creating a saga
            async with self.pool.acquire() as conn:
                await inventory.validate_skus(conn, inventory.merge_lines(body["lines"]))
        order_id = uuid.uuid4()
        try:
            async with self.pool.acquire() as conn, conn.transaction():
                await idem.claim(conn, SCOPE, key, h, resource_id=str(order_id))
                await conn.execute(
                    """INSERT INTO orders (order_id, idempotency_key, request, state, payment_token,
                                           lease_owner, lease_until, lease_epoch, event_seq)
                       VALUES ($1,$2,$3,'PENDING',$4,$5, now() + make_interval(secs => $6), 1, 1)""",
                    order_id, key, body, body.get("payment_token") or "tok_random", self.replica, settings.lease_s)
                await self._event(conn, order_id, 1, "ORDER_CREATED", None, "PENDING", {"request": body})
        except idem.Duplicate:
            return await self._result(key, h, replay=True)

        metrics.inc("checkouts_started")
        try:
            await self.drive(Ctx(order_id, 1, foreground=True), fault)
        except LeaseLost:
            metrics.inc("saga_lease_lost")
        except Exception:  # e.g. DB blip: the saga is persisted; recovery finishes it, we wait below
            log.exception("checkout %s interrupted; leaving it to recovery", order_id)
            metrics.inc("saga_foreground_errors")
        return await self._result(key, h)

    async def _result(self, key: str, h: str, replay: bool = False) -> tuple[int, dict]:
        async def derive():
            async with self.pool.acquire() as conn:
                oid = await conn.fetchval("SELECT order_id FROM orders WHERE idempotency_key=$1", key)
                view = await order_view(conn, oid) if oid else None
            if view and view["state"] in REPORTABLE:
                return HTTP_STATUS[view["state"]], view
            return None
        return await idem.wait_for_result(self.pool, SCOPE, key, h, settings.replay_wait_s, derive, replay)

    # ------------------------------------------------------------ driver
    async def drive(self, ctx: Ctx, fault: Optional[str] = None) -> None:
        for _ in range(64):  # hard stop against any logic loop
            o = await self.pool.fetchrow(
                """SELECT *, EXTRACT(EPOCH FROM now() - payment_started_at)::float8 AS payment_age_s
                     FROM orders WHERE order_id=$1""", ctx.order_id)
            if o["lease_epoch"] != ctx.epoch:
                raise LeaseLost()
            state = o["state"]
            if state in TERMINAL:
                metrics.inc(f"orders_{state.lower()}")
                return
            if state == "PAYMENT_UNKNOWN" and ctx.foreground:
                return  # answer 202 now; reconciliation continues in the background
            step = {
                "PENDING": self._step_pending, "RESERVED": self._step_reserved,
                "PAYMENT_PENDING": self._step_reconcile, "PAYMENT_UNKNOWN": self._step_reconcile,
                "PAID": self._step_paid, "ALLOCATED": self._step_allocated,
                "COMPENSATING": self._step_compensating,
            }[state]
            if await step(ctx, o, fault if ctx.foreground else None):
                return  # step yielded (scheduled a retry with backoff)
        log.error("saga %s exceeded step limit", ctx.order_id)

    # ------------------------------------------------------------ persistence helpers
    async def _event(self, conn, order_id, seq, etype, frm, to, payload=None) -> None:
        await conn.execute(
            """INSERT INTO order_events (order_id, seq, type, from_state, to_state, payload, replica)
               VALUES ($1,$2,$3,$4,$5,$6,$7)""", order_id, seq, etype, frm, to, payload, self.replica)

    async def _transition(self, conn, ctx: Ctx, frm: str, to: str, etype: str, payload=None, **cols) -> None:
        """Guarded CAS on (state, lease_epoch) + lease renewal + gapless event — one statement pair."""
        sets = ["state=$4", "updated_at=now()", "event_seq=event_seq+1",
                "lease_until=now() + make_interval(secs => $5)"]
        args: list = [ctx.order_id, frm, ctx.epoch, to, settings.lease_s]
        for col, val in cols.items():
            assert col in _COLUMNS, col
            if val is NOW:
                sets.append(f"{col}=now()")
            else:
                args.append(val)
                sets.append(f"{col}=${len(args)}")
        seq = await conn.fetchval(
            f"UPDATE orders SET {', '.join(sets)} WHERE order_id=$1 AND state=$2 AND lease_epoch=$3 RETURNING event_seq",
            *args)
        if seq is None:
            raise LeaseLost()
        await self._event(conn, ctx.order_id, seq, etype, frm, to, payload)

    async def _yield(self, ctx: Ctx, attempts: int, min_delay: float = 0.5) -> bool:
        delay = min(settings.max_backoff_s, max(min_delay, 0.5 * (2 ** attempts)))
        n = await self.pool.execute(
            """UPDATE orders SET lease_owner=NULL, lease_until=now(), attempts=attempts+1,
                      next_attempt_at=now() + make_interval(secs => $3)
                WHERE order_id=$1 AND lease_epoch=$2""", ctx.order_id, ctx.epoch, delay)
        if n.endswith(" 0"):
            raise LeaseLost()
        return True

    async def _tx(self, fn):
        async def run(_attempt):
            async with self.pool.acquire() as conn, conn.transaction():
                return await fn(conn)
        return await with_retries(run)

    # ------------------------------------------------------------ steps
    async def _step_pending(self, ctx: Ctx, o, fault) -> None:
        req = o["request"]
        if req.get("reservation_id"):
            rid = uuid.UUID(req["reservation_id"])

            async def confirm(conn):
                ok = await conn.fetchval(
                    """UPDATE reservations SET status='CONFIRMED', order_id=$2
                        WHERE reservation_id=$1 AND status='ACTIVE' AND expires_at > now() RETURNING 1""",
                    rid, ctx.order_id)
                if not ok:
                    cur = await conn.fetchrow(
                        "SELECT status, expires_at <= now() AS expired FROM reservations WHERE reservation_id=$1", rid)
                    if cur is None:
                        to, code = "RESERVATION_NOT_ACTIVE", "RESERVATION_NOT_FOUND"
                    elif cur["status"] == "EXPIRED" or (cur["status"] == "ACTIVE" and cur["expired"]):
                        to, code = "RESERVATION_EXPIRED", "RESERVATION_EXPIRED"
                    else:
                        to, code = "RESERVATION_NOT_ACTIVE", f"RESERVATION_{cur['status']}"
                    await self._transition(conn, ctx, "PENDING", to, "RESERVATION_REJECTED", {"reason": code},
                                           error_code=code)
                    return
                amount = await conn.fetchval(
                    """SELECT SUM(l.qty * s.price_minor)::bigint FROM reservation_lines l JOIN skus s USING (sku)
                        WHERE l.reservation_id=$1""", rid)
                await self._transition(conn, ctx, "PENDING", "RESERVED", "RESERVATION_CONFIRMED",
                                       {"reservation_id": str(rid)}, reservation_id=rid, amount_minor=amount)
            await self._tx(confirm)
        else:
            ship = req.get("ship_to") or DEFAULT_SHIP_TO

            async def advance(conn, result):
                await self._transition(conn, ctx, "PENDING", "RESERVED", "RESERVATION_CONFIRMED",
                                       {"reservation_id": result["reservation_id"], "plan": result["plan"]},
                                       reservation_id=uuid.UUID(result["reservation_id"]),
                                       amount_minor=result["amount_minor"])

            async def out_of_stock(err):
                await self._tx(lambda conn: self._transition(conn, ctx, "PENDING", "OUT_OF_STOCK", "OUT_OF_STOCK",
                                                             err.body(), error_code="OUT_OF_STOCK"))
            try:
                await inventory.create_reservation(self.pool, lines=req["lines"], lat=ship["lat"], lon=ship["lon"],
                                                   status="CONFIRMED", order_id=ctx.order_id,
                                                   in_txn=advance, on_out_of_stock=out_of_stock)
            except UnknownSku as err:  # catalogue changed under us
                await self._tx(lambda conn: self._transition(conn, ctx, "PENDING", "OUT_OF_STOCK", "OUT_OF_STOCK",
                                                             err.body(), error_code=err.code))
        if fault == "crash_after_reserve":
            _kill_self("after reserve")

    async def _step_reserved(self, ctx: Ctx, o, fault) -> Optional[bool]:
        # Write-ahead: persist the *intent* to charge before the call leaves the process.
        await self._tx(lambda conn: self._transition(conn, ctx, "RESERVED", "PAYMENT_PENDING", "PAYMENT_REQUESTED",
                                                     {"amount_minor": o["amount_minor"]},
                                                     payment_status="PENDING", payment_started_at=NOW))
        if fault == "crash_before_payment":
            _kill_self("before payment")
        result = await self.payments.charge(str(ctx.order_id), o["amount_minor"], o["payment_token"])
        if result is ChargeResult.APPROVED and fault == "crash_after_payment":
            _kill_self("after payment succeeded, before it was recorded")
        return await self._apply_charge(ctx, "PAYMENT_PENDING", result, o["attempts"])

    async def _apply_charge(self, ctx: Ctx, frm: str, result: ChargeResult, attempts: int) -> Optional[bool]:
        if result is ChargeResult.APPROVED:
            await self._tx(lambda conn: self._transition(conn, ctx, frm, "PAID", "PAYMENT_CAPTURED",
                                                         payment_status="CHARGED"))
        elif result is ChargeResult.DECLINED:
            await self._begin_compensation(ctx, frm, "PAYMENT_DECLINED", "PAYMENT_DECLINED", payment_status="DECLINED")
        else:
            if frm != "PAYMENT_UNKNOWN":
                await self._tx(lambda conn: self._transition(
                    conn, ctx, frm, "PAYMENT_UNKNOWN", "PAYMENT_OUTCOME_UNKNOWN",
                    {"policy": "hold stock, never confirm; reconcile by query, then void after grace"},
                    payment_status="UNKNOWN"))
            return await self._yield(ctx, attempts, min_delay=1.0)
        return None

    async def _step_reconcile(self, ctx: Ctx, o, fault) -> Optional[bool]:
        """Resolve an unknown payment. Never guesses: the provider's ledger is the source of truth,
        and VOID is a tombstone that makes 'not charged' final (a late charge is then rejected)."""
        frm = o["state"]
        if frm == "PAYMENT_PENDING":  # we crashed with a charge possibly in flight
            await self._tx(lambda conn: self._transition(conn, ctx, frm, "PAYMENT_UNKNOWN", "PAYMENT_OUTCOME_UNKNOWN",
                                                         {"reason": "saga resumed with charge in flight"},
                                                         payment_status="UNKNOWN"))
            frm = "PAYMENT_UNKNOWN"
        key = str(ctx.order_id)
        status = await self.payments.query(key)
        metrics.inc("payment_reconcile_queries")
        if status == "CHARGED":
            return await self._apply_charge(ctx, frm, ChargeResult.APPROVED, o["attempts"])
        if status == "DECLINED":
            return await self._apply_charge(ctx, frm, ChargeResult.DECLINED, o["attempts"])
        if status in ("VOIDED", "REFUNDED"):
            await self._begin_compensation(ctx, frm, "PAYMENT_FAILED", "PAYMENT_NOT_CAPTURED", payment_status=status)
            return None
        if status == "NOT_FOUND":
            if (o["payment_age_s"] or 0) < settings.unknown_grace_s:
                return await self._yield(ctx, o["attempts"], min_delay=1.0)  # give a slow charge time to land
            v = await self.payments.void(key)
            if v == "VOIDED":
                metrics.inc("payment_voided")
                await self._begin_compensation(ctx, frm, "PAYMENT_FAILED", "PAYMENT_NOT_CAPTURED",
                                               payment_status="VOIDED")
                return None
            if v == "CHARGED":  # the charge won the race against our void: keep it and ship
                return await self._apply_charge(ctx, frm, ChargeResult.APPROVED, o["attempts"])
            if v == "DECLINED":
                return await self._apply_charge(ctx, frm, ChargeResult.DECLINED, o["attempts"])
        return await self._yield(ctx, o["attempts"])  # provider unreachable: back off

    async def _step_paid(self, ctx: Ctx, o, fault) -> None:
        if fault == "fail_allocation":
            await self._begin_compensation(ctx, "PAID", "FAILED_REFUNDED", "ALLOCATION_FAILED")
            return

        async def allocate(conn):
            r = await conn.fetchrow("SELECT ship_lat, ship_lon FROM reservations WHERE reservation_id=$1",
                                    o["reservation_id"])
            report = None
            if settings.reoptimise_at_allocation:
                report = await inventory.reoptimise_holds(conn, o["reservation_id"], r["ship_lat"], r["ship_lon"])
            lines = await inventory.consume_holds(conn, o["reservation_id"], ctx.order_id)
            await conn.execute("UPDATE reservations SET status='CONSUMED', closed_at=now() WHERE reservation_id=$1",
                               o["reservation_id"])
            shipments: dict[str, dict] = {}
            for ln in lines:
                shipments.setdefault(ln["node_id"], {})
                shipments[ln["node_id"]][ln["sku"]] = shipments[ln["node_id"]].get(ln["sku"], 0) + ln["qty"]
            await self._transition(conn, ctx, "PAID", "ALLOCATED", "ALLOCATED",
                                   {"shipments": shipments, "reoptimised": bool(report and report["reoptimised"])},
                                   explain=report)
        await self._tx(allocate)
        if fault == "crash_after_allocation":
            _kill_self("after allocation, before confirm")

    async def _step_allocated(self, ctx: Ctx, o, fault) -> None:
        await self._tx(lambda conn: self._transition(conn, ctx, "ALLOCATED", "CONFIRMED", "ORDER_CONFIRMED"))

    # ------------------------------------------------------------ compensation
    async def _begin_compensation(self, ctx: Ctx, frm: str, final: str, code: str, **cols) -> None:
        await self._tx(lambda conn: self._transition(conn, ctx, frm, "COMPENSATING", "COMPENSATION_STARTED",
                                                     {"target": final, "reason": code},
                                                     failure_state=final, error_code=code, **cols))
        o = await self.pool.fetchrow("SELECT * FROM orders WHERE order_id=$1", ctx.order_id)
        await self._step_compensating(ctx, o, None)

    async def _step_compensating(self, ctx: Ctx, o, fault) -> Optional[bool]:
        """Each undo is idempotent and guarded, so it is safe to re-run after a crash at any point."""
        async def undo_allocation(conn):
            n = await inventory.unallocate(conn, ctx.order_id)
            if n:
                await self._transition(conn, ctx, "COMPENSATING", "COMPENSATING", "ALLOCATION_REVERSED", {"units": n})
        await self._tx(undo_allocation)

        if o["payment_status"] == "CHARGED":
            if await self.payments.refund(str(ctx.order_id)) != "REFUNDED":
                return await self._yield(ctx, o["attempts"])
            metrics.inc("payment_refunded")
            await self._tx(lambda conn: self._transition(conn, ctx, "COMPENSATING", "COMPENSATING", "PAYMENT_REFUNDED",
                                                         payment_status="REFUNDED"))

        async def release_and_finish(conn):
            if o["reservation_id"]:
                released = await conn.fetchval(
                    """UPDATE reservations SET status='RELEASED', closed_at=now()
                        WHERE reservation_id=$1 AND status='CONFIRMED' RETURNING 1""", o["reservation_id"])
                if released:
                    units = await inventory.release_holds(conn, o["reservation_id"])
                    await self._transition(conn, ctx, "COMPENSATING", "COMPENSATING", "HOLDS_RELEASED", {"units": units})
            await self._transition(conn, ctx, "COMPENSATING", o["failure_state"], "ORDER_FAILED",
                                   {"reason": o["error_code"]})
        await self._tx(release_and_finish)
        return None

    # ------------------------------------------------------------ background loops
    async def recover_once(self) -> int:
        """Claim sagas whose lease expired (owner crashed / yielded) and resume them."""
        rows = await self.pool.fetch(
            """UPDATE orders o
                  SET lease_owner=$1, lease_until=now() + make_interval(secs => $2), lease_epoch=o.lease_epoch + 1
                 FROM (SELECT order_id, lease_owner AS prev_owner FROM orders
                        WHERE state = ANY($3::text[]) AND (lease_until IS NULL OR lease_until < now())
                          AND next_attempt_at <= now()
                        ORDER BY next_attempt_at LIMIT $4 FOR UPDATE SKIP LOCKED) c
                WHERE o.order_id = c.order_id
            RETURNING o.order_id, o.lease_epoch, o.state, c.prev_owner""",
            self.replica, settings.lease_s, list(OPEN), settings.recovery_batch)

        async def resume(r):
            ctx = Ctx(r["order_id"], r["lease_epoch"], foreground=False)
            try:
                if r["prev_owner"]:  # lease expired while owned -> the owner died or stalled
                    metrics.inc("saga_recovered_after_crash")
                    await self._tx(lambda conn: self._transition(
                        conn, ctx, r["state"], r["state"], "SAGA_RESUMED",
                        {"previous_owner": r["prev_owner"], "new_owner": self.replica}))
                await self.drive(ctx)
            except LeaseLost:
                metrics.inc("saga_lease_lost")
            except Exception:  # keep the loop alive; the lease will expire and it is retried
                log.exception("resume failed for %s", r["order_id"])
                metrics.inc("saga_resume_errors")
        await asyncio.gather(*(resume(r) for r in rows))
        return len(rows)

    async def sweep_expired_once(self, limit: int = 1000) -> int:
        """Release expired cart holds. Runs on every replica; SKIP LOCKED splits the work."""
        n = 0
        for _ in range(limit):
            async def one(conn):
                rid = await conn.fetchval(
                    """UPDATE reservations SET status='EXPIRED', closed_at=now()
                        WHERE reservation_id = (SELECT reservation_id FROM reservations
                                                 WHERE status='ACTIVE' AND expires_at <= now()
                                                 ORDER BY expires_at LIMIT 1 FOR UPDATE SKIP LOCKED)
                    RETURNING reservation_id""")
                if rid is not None:
                    await inventory.release_holds(conn, rid)
                return rid
            if await self._tx(one) is None:
                break
            n += 1
        if n:
            metrics.inc("holds_expired", n)
        return n
