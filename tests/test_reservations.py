"""Reservations across two replicas: expiry without API calls, zero oversell under races,
safety stock, hot-SKU shards, idempotency."""
from __future__ import annotations

import asyncio
import random
import time

import httpx

from tests import fixtures as fx
from tests.conftest import HOLD_TTL, invariants, key, reset, stock, wait_until


def test_hold_then_expiry_without_any_api_call(api):
    reset(api, fx.single("A", 10))
    r = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "A", "qty": 3}]},
                   headers={"Idempotency-Key": key()})
    assert r.status_code == 201, r.text
    t = stock(api, "A")["totals"]
    assert (t["available"], t["reserved"]) == (7, 3)
    time.sleep(HOLD_TTL + 1.0)  # no calls: the sweeper on either replica must release it
    t = wait_until(lambda: (lambda x: x if x["reserved"] == 0 else None)(stock(api, "A")["totals"]), 5)
    assert (t["available"], t["reserved"]) == (10, 0)
    assert httpx.get(f"{api.url('r2')}/reservations/{r.json()['reservation_id']}").json()["status"] == "EXPIRED"
    assert invariants(api)["ok"]


def test_safety_stock_is_never_sold_online(api):
    reset(api, fx.safety_stock())
    one = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "A", "qty": 1}]},
                     headers={"Idempotency-Key": key()}).json()
    assert one["plan"]["nodes"][0]["node"] == "S7"       # nearest, 1 unit sellable
    two = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "A", "qty": 2}]},
                     headers={"Idempotency-Key": key()}).json()
    assert [n["node"] for n in two["plan"]["nodes"]] == ["W1"]  # S7 has nothing left above safety
    s7 = next(n for n in stock(api, "A")["nodes"] if n["node_id"] == "S7")
    assert s7["online_free"] == 0 and s7["total"] - s7["reserved"] - s7["sold"] >= 2


async def test_last_unit_race_one_checkout_per_replica(api):
    async with httpx.AsyncClient(timeout=30) as c:
        for _ in range(15):
            reset(api, fx.single("B", 1))
            body = {"lines": [{"sku": "B", "qty": 1}], "payment_token": "tok_ok"}
            a, b = await asyncio.gather(
                c.post(f"{api.url('r1')}/checkout", json=body, headers={"Idempotency-Key": key()}),
                c.post(f"{api.url('r2')}/checkout", json=body, headers={"Idempotency-Key": key()}))
            assert sorted([a.status_code, b.status_code]) == [201, 409], (a.text, b.text)
            loser = a if a.status_code == 409 else b
            assert loser.json()["state"] == "OUT_OF_STOCK"
            assert stock(api, "B")["totals"]["sold"] == 1
    assert invariants(api)["ok"]


async def test_reservation_storm_never_oversells(api):
    reset(api, fx.multi_sku(n_skus=3, per_node=10, nodes=4))  # 120 units
    rng = random.Random(5)

    async def one(c, i):
        lines = [{"sku": s, "qty": rng.randint(1, 3)} for s in rng.sample(["K0", "K1", "K2"], rng.randint(1, 2))]
        r = await c.post(f"{api.url('r1' if i % 2 else 'r2')}/reservations", json={"lines": lines},
                         headers={"Idempotency-Key": key()})
        return r.status_code, lines, r.json()

    async with httpx.AsyncClient(timeout=60, limits=httpx.Limits(max_connections=200)) as c:
        results = await asyncio.gather(*(one(c, i) for i in range(300)))
        assert {code for code, _, _ in results} <= {201, 409}
        # Each granted reservation holds exactly what it asked for (holds may since have expired:
        # the test TTL is 3 s, so we check each reservation's own hold ledger, not live totals).
        granted = 0
        for code, lines, body in results:
            if code != 201:
                continue
            res = (await c.get(f"{api.url('r1')}/reservations/{body['reservation_id']}")).json()
            assert sum(h["qty"] for h in res["holds"]) == sum(l["qty"] for l in lines)
            granted += sum(l["qty"] for l in lines)
    assert granted <= 120, "more units granted than exist online"
    assert any(code == 409 for code, _, _ in results)  # demand (~600 units) exceeded supply
    inv = invariants(api)
    assert inv["ok"], inv["violations"]


async def test_hot_sku_shards_exact_count_under_contention(api):
    reset(api, fx.single("HOT", 150), shards_by_sku={"HOT": 8})
    async with httpx.AsyncClient(timeout=60, limits=httpx.Limits(max_connections=200)) as c:
        rs = await asyncio.gather(*(c.post(f"{api.url('r1' if i % 2 else 'r2')}/reservations",
                                           json={"lines": [{"sku": "HOT", "qty": 1}]},
                                           headers={"Idempotency-Key": key()}) for i in range(200)))
    codes = [r.status_code for r in rs]
    assert codes.count(201) == 150 and codes.count(409) == 50
    t = stock(api, "HOT")["totals"]
    assert t["reserved"] == 150 and stock(api, "HOT")["nodes"][0]["shards"] == 8
    assert invariants(api)["ok"]


def test_multi_unit_line_spans_shards_after_fragmentation(api):
    reset(api, fx.single("HOT", 8), shards_by_sku={"HOT": 4})  # 2 units per shard
    for _ in range(3):  # take one unit from three shards -> 1+1+1+2 left
        assert httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "HOT", "qty": 1}]},
                          headers={"Idempotency-Key": key()}).status_code == 201
    r = httpx.post(f"{api.url('r2')}/reservations", json={"lines": [{"sku": "HOT", "qty": 5}]},
                   headers={"Idempotency-Key": key()})
    assert r.status_code == 201, r.text
    assert stock(api, "HOT")["totals"]["online_free"] == 0 and invariants(api)["ok"]


async def test_idempotent_reservation_concurrent_replays_hold_once(api):
    reset(api, fx.single("A", 10))
    k = key()
    body = {"lines": [{"sku": "A", "qty": 4}]}
    async with httpx.AsyncClient(timeout=30) as c:
        rs = await asyncio.gather(*(c.post(f"{api.url('r1' if i % 2 else 'r2')}/reservations", json=body,
                                           headers={"Idempotency-Key": k}) for i in range(12)))
    assert {r.status_code for r in rs} == {201}
    assert len({r.json()["reservation_id"] for r in rs}) == 1
    assert stock(api, "A")["totals"]["reserved"] == 4


def test_idempotency_key_rules(api):
    reset(api, fx.single("A", 10))
    k = key()
    ok = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "A", "qty": 1}]},
                    headers={"Idempotency-Key": k})
    assert ok.status_code == 201
    other = httpx.post(f"{api.url('r2')}/reservations", json={"lines": [{"sku": "A", "qty": 2}]},
                       headers={"Idempotency-Key": k})
    assert other.status_code == 422
    missing = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "A", "qty": 1}]})
    assert missing.status_code == 400
    unknown = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "NOPE", "qty": 1}]},
                         headers={"Idempotency-Key": key()})
    assert unknown.status_code == 422 and unknown.json()["error"] == "UNKNOWN_SKU"
    oos_key = key()
    oos = [httpx.post(f"{api.url(r)}/reservations", json={"lines": [{"sku": "A", "qty": 50}]},
                      headers={"Idempotency-Key": oos_key}) for r in ("r1", "r2")]
    assert [r.status_code for r in oos] == [409, 409] and oos[0].json() == oos[1].json()


def test_explicit_release_returns_stock(api):
    reset(api, fx.single("A", 10))
    rid = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "A", "qty": 6}]},
                     headers={"Idempotency-Key": key()}).json()["reservation_id"]
    k = key()
    first = httpx.delete(f"{api.url('r2')}/reservations/{rid}", headers={"Idempotency-Key": k})
    again = httpx.delete(f"{api.url('r1')}/reservations/{rid}", headers={"Idempotency-Key": k})
    assert first.status_code == again.status_code == 200 and first.json() == again.json()
    assert stock(api, "A")["totals"]["reserved"] == 0
    assert httpx.delete(f"{api.url('r1')}/reservations/{rid}", headers={"Idempotency-Key": key()}).status_code == 409
