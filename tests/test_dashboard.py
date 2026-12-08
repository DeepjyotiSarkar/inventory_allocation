"""The dashboard is served by every replica and is fed only by public endpoints."""
import httpx

from tests import fixtures as fx
from tests.conftest import reset


def test_dashboard_is_served_and_root_redirects(api):
    page = httpx.get(f"{api.url('r1')}/ui/")
    assert page.status_code == 200 and "Flash-sale control room" in page.text
    root = httpx.get(f"{api.url('r2')}/", follow_redirects=False)
    assert root.status_code == 307 and root.headers["location"] == "/ui/"


def test_catalog_reports_live_online_stock(api):
    reset(api, fx.safety_stock())  # S7: 3 units, safety 2 -> 1 online; W1: 10 -> total online 11
    before = httpx.get(f"{api.url('r1')}/catalog").json()["skus"]
    assert before == [{"sku": "A", "price_minor": 100_000, "online_free": 11, "sold": 0, "nodes": 2}]
    httpx.post(f"{api.url('r1')}/checkout", json={"lines": [{"sku": "A", "qty": 2}], "payment_token": "tok_ok"},
               headers={"Idempotency-Key": "dash-1"}).raise_for_status()
    after = httpx.get(f"{api.url('r2')}/catalog").json()["skus"][0]
    assert (after["online_free"], after["sold"]) == (9, 2)
