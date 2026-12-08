"""Mock payment provider.

Random mode (token 'tok_random'): 15% DECLINED, 5% TIMEOUT, 80% CHARGED.
A TIMEOUT is a *real* unknown: the response is delayed past the client's timeout and the charge
  (a) was already captured, (b) never happens, or (c) lands late, after the delay —
so the caller genuinely cannot tell from the timeout alone.

Deterministic tokens for tests: tok_ok, tok_decline, tok_timeout_charged, tok_timeout_lost,
tok_timeout_late, tok_slow_ok (approves after 0.6 s, inside the client timeout).

Every operation is idempotent per key (the merchant's order_id). VOID writes a tombstone: if the
charge never landed, it can never land afterwards. That is what lets the merchant turn
"unknown" into a definitive "not charged".
"""
from __future__ import annotations

import asyncio
import os
import random
from collections import defaultdict

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

P_DECLINE = float(os.getenv("P_DECLINE", "0.15"))
P_TIMEOUT = float(os.getenv("P_TIMEOUT", "0.05"))
TIMEOUT_DELAY_S = float(os.getenv("TIMEOUT_DELAY_SECONDS", "4"))  # > merchant client timeout (2 s)

app = FastAPI(title="payment-mock")
ledger: dict[str, dict] = {}
locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
rng = random.Random(int(os.getenv("PAYMENT_SEED", "1234")))
stats: defaultdict[str, int] = defaultdict(int)


class ChargeIn(BaseModel):
    idempotency_key: str
    amount_minor: int
    token: str = "tok_random"


def _decide(token: str) -> str:
    if token in ("tok_ok", "tok_decline", "tok_timeout_charged", "tok_timeout_lost", "tok_timeout_late", "tok_slow_ok"):
        return token
    x = rng.random()
    if x < P_DECLINE:
        return "tok_decline"
    if x < P_DECLINE + P_TIMEOUT:
        return rng.choice(["tok_timeout_charged", "tok_timeout_lost", "tok_timeout_late"])
    return "tok_ok"


def _view(key: str) -> dict:
    e = ledger[key]
    return {"idempotency_key": key, "status": e["status"], "amount_minor": e["amount_minor"]}


@app.post("/charges")
async def charge(body: ChargeIn):
    key = body.idempotency_key
    async with locks[key]:
        if key in ledger:  # idempotent replay, or a late attempt against a tombstone
            stats["replayed"] += 1
            e = ledger[key]
            return JSONResponse(_view(key), status_code=402 if e["status"] == "DECLINED" else 200)
        outcome = _decide(body.token)
        stats[outcome] += 1
        if outcome == "tok_decline":
            ledger[key] = {"status": "DECLINED", "amount_minor": body.amount_minor}
            return JSONResponse(_view(key), status_code=402)
        if outcome in ("tok_ok", "tok_timeout_charged"):
            ledger[key] = {"status": "CHARGED", "amount_minor": body.amount_minor}
    if outcome == "tok_slow_ok":
        await asyncio.sleep(0.6)
        async with locks[key]:
            ledger.setdefault(key, {"status": "CHARGED", "amount_minor": body.amount_minor})
            return _view(key)
    if outcome.startswith("tok_timeout"):
        await asyncio.sleep(TIMEOUT_DELAY_S)  # the client has given up by now
        if outcome == "tok_timeout_late":
            async with locks[key]:
                if key not in ledger:  # a VOID tombstone in the meantime blocks the late capture
                    ledger[key] = {"status": "CHARGED", "amount_minor": body.amount_minor}
        return JSONResponse({"status": "GATEWAY_TIMEOUT"}, status_code=504)
    return _view(key)


@app.get("/charges/{key}")
async def get_charge(key: str):
    if key not in ledger:
        return JSONResponse({"idempotency_key": key, "status": "NOT_FOUND"}, status_code=404)
    return _view(key)


@app.post("/charges/{key}/void")
async def void(key: str):
    async with locks[key]:
        if key not in ledger:
            ledger[key] = {"status": "VOIDED", "amount_minor": 0}
            stats["voided"] += 1
        return _view(key)


@app.post("/charges/{key}/refund")
async def refund(key: str):
    async with locks[key]:
        e = ledger.get(key)
        if e is None:
            return JSONResponse({"idempotency_key": key, "status": "NOT_FOUND"}, status_code=404)
        if e["status"] == "CHARGED":
            e["status"] = "REFUNDED"
            stats["refunded"] += 1
        return _view(key)


@app.get("/ledger")
async def get_ledger():
    captured = sum(e["amount_minor"] for e in ledger.values() if e["status"] == "CHARGED")
    by_status: defaultdict[str, int] = defaultdict(int)
    for e in ledger.values():
        by_status[e["status"]] += 1
    return {"net_captured_minor": captured, "by_status": dict(by_status), "decisions": dict(stats),
            "charged_keys": sorted(k for k, e in ledger.items() if e["status"] == "CHARGED")}


@app.post("/reset")
async def reset():
    ledger.clear()
    stats.clear()
    return {"ok": True}


@app.get("/health")
async def health():
    return {"status": "ok"}
