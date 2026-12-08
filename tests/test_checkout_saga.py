"""Checkout saga: compensation, unknown payments, idempotent replay mid-flight, kill -9 recovery,
event ordering."""
from __future__ import annotations

import asyncio
import time

import httpx

from tests import fixtures as fx
from tests.conftest import HOLD_TTL, invariants, key, live, reset, stock, wait_until

TERMINAL = {"CONFIRMED", "OUT_OF_STOCK", "RESERVATION_EXPIRED", "RESERVATION_NOT_ACTIVE",
            "PAYMENT_DECLINED", "PAYMENT_FAILED", "FAILED_REFUNDED"}


def checkout(api, replica, body, k=None, fault=None, timeout=30):
    h = {"Idempotency-Key": k or key()}
    if fault:
        h["X-Fault"] = fault
    return httpx.post(f"{api.url(replica)}/checkout", json=body, headers=h, timeout=timeout)


def order(api, oid, replica=None):
    return httpx.get(f"{api.url(replica or live(api))}/orders/{oid}", timeout=10).json()


def events(api, oid):
    return httpx.get(f"{api.url(live(api))}/orders/{oid}/events").json()["events"]


def assert_event_chain(evts):
    """Gapless per-order sequence and a connected state chain: no lost or reordered events."""
    assert [e["seq"] for e in evts] == list(range(1, len(evts) + 1))
    assert evts[0]["type"] == "ORDER_CREATED"
    for prev, cur in zip(evts, evts[1:]):
        assert cur["from_state"] == prev["to_state"], (prev, cur)


def ledger(api):
    return httpx.get(f"{api.pay}/ledger").json()


def final(api, oid, timeout=20):
    return wait_until(lambda: (lambda o: o if o["state"] in TERMINAL else None)(order(api, oid)), timeout)


# ---------------------------------------------------------------------------------------------
def test_payment_declined_releases_exactly_what_was_held(api):
    reset(api, fx.single("A", 10))
    rid = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "A", "qty": 3}]},
                     headers={"Idempotency-Key": key()}).json()["reservation_id"]
    before = stock(api, "A")["totals"]
    r = checkout(api, "r2", {"reservation_id": rid, "payment_token": "tok_decline"})
    assert r.status_code == 402 and r.json()["state"] == "PAYMENT_DECLINED"
    after = stock(api, "A")["totals"]
    assert (after["available"], after["reserved"], after["sold"]) == (10, 0, 0)  # back to prior level
    assert before["reserved"] == 3
    types = [e["type"] for e in events(api, r.json()["order_id"])]
    assert types == ["ORDER_CREATED", "RESERVATION_CONFIRMED", "PAYMENT_REQUESTED", "COMPENSATION_STARTED",
                     "HOLDS_RELEASED", "ORDER_FAILED"]
    assert httpx.get(f"{api.url('r1')}/reservations/{rid}").json()["status"] == "RELEASED"
    assert invariants(api)["ok"]


def test_payment_unknown_then_charged_holds_stock_then_confirms(api):
    reset(api, fx.single("A", 5))
    r = checkout(api, "r1", {"lines": [{"sku": "A", "qty": 2}], "payment_token": "tok_timeout_charged"})
    assert r.status_code == 202 and r.json()["state"] == "PAYMENT_UNKNOWN"
    t = stock(api, "A")["totals"]
    assert (t["reserved"], t["sold"]) == (2, 0)  # neither released nor confirmed while unknown
    o = final(api, r.json()["order_id"])
    assert o["state"] == "CONFIRMED" and o["payment_status"] == "CHARGED"
    assert ledger(api)["net_captured_minor"] == o["amount_minor"]
    assert stock(api, "A")["totals"]["sold"] == 2
    assert_event_chain(events(api, o["order_id"]))


def test_payment_unknown_never_charged_is_voided_and_released(api):
    reset(api, fx.single("A", 5))
    r = checkout(api, "r2", {"lines": [{"sku": "A", "qty": 2}], "payment_token": "tok_timeout_lost"})
    assert r.status_code == 202
    o = final(api, r.json()["order_id"])
    assert o["state"] == "PAYMENT_FAILED" and o["payment_status"] == "VOIDED"
    assert stock(api, "A")["totals"]["reserved"] == 0 and ledger(api)["net_captured_minor"] == 0


def test_late_charge_after_void_can_never_land(api):
    """The charge arrives at the provider AFTER we voided: the tombstone must block it."""
    reset(api, fx.single("A", 5))
    r = checkout(api, "r1", {"lines": [{"sku": "A", "qty": 1}], "payment_token": "tok_timeout_late"})
    o = final(api, r.json()["order_id"])
    time.sleep(3)  # let the delayed provider-side capture attempt fire
    led = ledger(api)
    if o["state"] == "PAYMENT_FAILED":
        assert led["net_captured_minor"] == 0 and o["order_id"] not in led["charged_keys"]
    else:  # charge won the race before the void: then we must have shipped it
        assert o["state"] == "CONFIRMED" and led["net_captured_minor"] == o["amount_minor"]


def test_fewest_shipments_end_to_end_and_explain_api(api):
    reset(api, fx.fewest_shipments())
    r = checkout(api, "r1", {"lines": [{"sku": s, "qty": 1} for s in "ABC"], "payment_token": "tok_ok"})
    assert r.status_code == 201
    assert [s["node"] for s in r.json()["shipments"]] == ["W2"]
    ex = httpx.get(f"{api.url('r2')}/orders/{r.json()['order_id']}/explain").json()
    placement = ex["at_placement"]
    assert placement["chosen"]["shipments"] == 1 and placement["greedy_baseline"]["shipments"] == 2
    assert placement["search"]["proven_optimal"] is True
    assert any(w["node"] == "W2" for w in placement["why_each_node"])


def test_reoptimisation_at_allocation_consolidates_when_stock_frees_up(api):
    """Cart placed while W2 was busy -> 2 shipments; W2 frees up before checkout -> 1 shipment."""
    reset(api, fx.fewest_shipments())
    blocker = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "C", "qty": 10}],
                                                                  "ship_to": {"lat": 13.3314, "lon": 77.5946}},
                         headers={"Idempotency-Key": key()}).json()  # ship-to near W2: takes W2's C
    assert [n["node"] for n in blocker["plan"]["nodes"]] == ["W2"]
    cart = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": s, "qty": 1} for s in "ABC"]},
                      headers={"Idempotency-Key": key()}).json()
    assert cart["plan"]["shipments"] == 2
    httpx.delete(f"{api.url('r2')}/reservations/{blocker['reservation_id']}", headers={"Idempotency-Key": key()})
    r = checkout(api, "r2", {"reservation_id": cart["reservation_id"], "payment_token": "tok_ok"})
    assert r.status_code == 201 and r.json()["shipment_count"] == 1
    ex = httpx.get(f"{api.url('r1')}/orders/{r.json()['order_id']}/explain").json()
    assert ex["at_allocation"]["reoptimised"] is True
    assert invariants(api)["ok"]


async def test_idempotent_replay_while_first_call_still_running(api):
    reset(api, fx.single("A", 5))
    body = {"lines": [{"sku": "A", "qty": 1}], "payment_token": "tok_slow_ok"}  # charge takes ~1 s
    async with httpx.AsyncClient(timeout=30) as c:
        first = asyncio.create_task(c.post(f"{api.url('r1')}/checkout", json=body, headers={"Idempotency-Key": "k-77"}))
        await asyncio.sleep(0.15)
        second = await c.post(f"{api.url('r2')}/checkout", json=body, headers={"Idempotency-Key": "k-77"})
        first = await first
    assert first.status_code == second.status_code == 201
    assert first.json() == second.json()
    orders = httpx.get(f"{api.url('r1')}/admin/orders").json()["orders"]
    assert [o["idempotency_key"] for o in orders] == ["k-77"]  # only one order exists
    assert stock(api, "A")["totals"]["sold"] == 1


def test_allocation_failure_refunds_and_releases(api):
    reset(api, fx.single("A", 5))
    r = checkout(api, "r1", {"lines": [{"sku": "A", "qty": 2}], "payment_token": "tok_ok"}, fault="fail_allocation")
    assert r.status_code == 500 and r.json()["state"] == "FAILED_REFUNDED"
    assert r.json()["payment_status"] == "REFUNDED"
    assert ledger(api)["net_captured_minor"] == 0
    t = stock(api, "A")["totals"]
    assert (t["reserved"], t["sold"], t["available"]) == (0, 0, 5)
    assert [e["type"] for e in events(api, r.json()["order_id"])][-3:] == ["PAYMENT_REFUNDED", "HOLDS_RELEASED",
                                                                           "ORDER_FAILED"]


def test_kill9_after_payment_before_recording_other_replica_finishes(api):
    """Worked example 'crash mid-saga': R1 dies right after the provider approved the charge."""
    reset(api, fx.single("A", 5))
    k = key()
    body = {"lines": [{"sku": "A", "qty": 2}], "payment_token": "tok_ok"}
    try:
        checkout(api, "r1", body, k=k, fault="crash_after_payment", timeout=10)
        raise AssertionError("r1 should have died")
    except httpx.HTTPError:
        pass
    assert api.procs["r1"].wait(timeout=5) == -9  # it really was SIGKILL
    oid = httpx.get(f"{api.url('r2')}/admin/orders").json()["orders"][0]["order_id"]
    o = wait_until(lambda: (lambda x: x if x["state"] == "CONFIRMED" else None)(order(api, oid, "r2")), 15)
    assert o["payment_status"] == "CHARGED" and ledger(api)["net_captured_minor"] == o["amount_minor"]
    evts = events(api, oid)
    resumed = [e for e in evts if e["type"] == "SAGA_RESUMED"]
    assert resumed and resumed[0]["replica"] == "r2" and resumed[0]["payload"]["previous_owner"] == "r1"
    assert_event_chain(evts)
    # The client retries with the same key and gets the real result.
    again = checkout(api, "r2", body, k=k)
    assert again.status_code == 201 and again.json()["order_id"] == oid
    assert stock(api, "A")["totals"]["reserved"] == 0 and invariants(api, "r2")["ok"]


def test_kill9_before_charge_sent_leaks_no_reservation(api):
    reset(api, fx.single("A", 5))
    try:
        checkout(api, "r2", {"lines": [{"sku": "A", "qty": 3}], "payment_token": "tok_ok"},
                 fault="crash_before_payment", timeout=10)
    except httpx.HTTPError:
        pass
    oid = httpx.get(f"{api.url('r1')}/admin/orders").json()["orders"][0]["order_id"]
    o = final(api, oid)
    assert o["state"] == "PAYMENT_FAILED" and o["payment_status"] == "VOIDED"  # never charged, now provably
    assert stock(api, "A")["totals"]["reserved"] == 0 and ledger(api)["net_captured_minor"] == 0


def test_kill9_after_reserve_resumes_forward(api):
    reset(api, fx.single("A", 5))
    try:
        checkout(api, "r1", {"lines": [{"sku": "A", "qty": 1}], "payment_token": "tok_ok"},
                 fault="crash_after_reserve", timeout=10)
    except httpx.HTTPError:
        pass
    oid = httpx.get(f"{api.url('r2')}/admin/orders").json()["orders"][0]["order_id"]
    assert final(api, oid)["state"] == "CONFIRMED"


def test_kill9_after_allocation_confirms_once(api):
    reset(api, fx.single("A", 5))
    try:
        checkout(api, "r2", {"lines": [{"sku": "A", "qty": 2}], "payment_token": "tok_ok"},
                 fault="crash_after_allocation", timeout=10)
    except httpx.HTTPError:
        pass
    oid = httpx.get(f"{api.url('r1')}/admin/orders").json()["orders"][0]["order_id"]
    assert final(api, oid)["state"] == "CONFIRMED"
    assert stock(api, "A")["totals"]["sold"] == 2  # allocated exactly once


def test_reservation_lifecycle_errors(api):
    reset(api, fx.single("A", 5))
    rid = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "A", "qty": 1}]},
                     headers={"Idempotency-Key": key()}).json()["reservation_id"]
    assert checkout(api, "r1", {"reservation_id": rid, "payment_token": "tok_ok"}).status_code == 201
    second = checkout(api, "r2", {"reservation_id": rid, "payment_token": "tok_ok"})
    assert second.status_code == 409 and second.json()["state"] == "RESERVATION_NOT_ACTIVE"
    rid2 = httpx.post(f"{api.url('r1')}/reservations", json={"lines": [{"sku": "A", "qty": 1}]},
                      headers={"Idempotency-Key": key()}).json()["reservation_id"]
    time.sleep(HOLD_TTL + 0.5)
    late = checkout(api, "r2", {"reservation_id": rid2, "payment_token": "tok_ok"})
    assert late.status_code == 410 and late.json()["state"] == "RESERVATION_EXPIRED"


async def test_events_are_gapless_and_ordered_for_every_order_under_load(api):
    reset(api, fx.multi_sku(n_skus=3, per_node=6, nodes=3))
    async with httpx.AsyncClient(timeout=60, limits=httpx.Limits(max_connections=100)) as c:
        rs = await asyncio.gather(*(c.post(f"{api.url('r1' if i % 2 else 'r2')}/checkout",
                                           json={"lines": [{"sku": f"K{i % 3}", "qty": 1}]},  # random payments
                                           headers={"Idempotency-Key": key()}) for i in range(80)))
    oids = [r.json()["order_id"] for r in rs]
    for oid in oids:
        final(api, oid, timeout=30)
    for oid in oids:
        assert_event_chain(events(api, oid))
    inv = invariants(api)
    assert inv["ok"] and inv["open_sagas"] == 0
    assert ledger(api)["net_captured_minor"] == inv["confirmed_revenue_minor"]
