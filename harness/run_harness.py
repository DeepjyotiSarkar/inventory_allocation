"""Load + chaos harness that mirrors the problem's Definition of Done.

  1. Reset to the flash-sale catalogue (50 SKUs, ~1,200 units, 205 nodes).
  2. Fire N concurrent checkouts across both replicas with the random payment mock
     (15% decline, 5% timeout-with-unknown-outcome).
  3. Optionally kill -9 one replica mid-run (--kill-cmd), restart it later (--restart-cmd).
  4. While running, sample /admin/invariants; afterwards wait until every saga is closed and
     reserved == 0, then check: invariants, safety stock, money (provider ledger == confirmed revenue),
     no order allocated without stock.
  5. Replay R random idempotency keys: identical status + body, and no new orders.
  6. Allocation quality: split-shipment rate of the engine vs nearest-node-per-line greedy, measured
     on the same stock snapshot each order saw at placement time (from the explain API).

Usage (against docker compose):
  python -m harness.run_harness --targets http://localhost:8001 http://localhost:8002 \
      --payment http://localhost:9000 --kill-cmd "docker compose kill -s SIGKILL api2" \
      --restart-cmd "docker compose start api2"
"""
from __future__ import annotations

import argparse
import asyncio
import json
import random
import subprocess
import time
import uuid

import httpx

CENTER = (12.9716, 77.5946)


def _ship_to(rng: random.Random) -> dict:
    return {"lat": round(CENTER[0] + rng.uniform(-0.25, 0.25), 5), "lon": round(CENTER[1] + rng.uniform(-0.25, 0.25), 5)}


def build_orders(n: int, n_skus: int, seed: int) -> list[dict]:
    rng = random.Random(seed)
    orders = []
    for _ in range(n):
        skus = rng.sample([f"SKU-{i + 1:03d}" for i in range(n_skus)], rng.choice([1, 1, 2, 2, 3]))
        orders.append({"key": f"h-{uuid.UUID(int=rng.getrandbits(128))}",
                       "body": {"lines": [{"sku": s, "qty": rng.choice([1, 1, 2])} for s in skus],
                                "ship_to": _ship_to(rng), "payment_token": "tok_random"}})
    return orders


async def _retry(fn, tries: int = 6):
    """Retry transport errors (dead replica, stale keep-alive socket). Safe for writes because
    every write carries an Idempotency-Key."""
    for i in range(tries):
        try:
            return await fn(i)
        except httpx.TransportError:
            if i == tries - 1:
                raise
            await asyncio.sleep(0.3 * (i + 1))


async def _get_json(c: httpx.AsyncClient, targets: list[str], path: str, tries: int = 20):
    last = None
    for i in range(tries):
        url = targets[i % len(targets)]
        try:
            r = await c.get(url + path, timeout=30)
            if r.status_code == 200:
                return r.json()
            last = r.text
        except httpx.HTTPError as exc:
            last = repr(exc)
        await asyncio.sleep(0.5)
    raise RuntimeError(f"GET {path} failed: {last}")


async def run(targets: list[str], payment: str, n: int = 5000, concurrency: int = 500, replays: int = 500,
              kill_cmd: str | None = None, restart_cmd: str | None = None, kill_at: float = 0.4,
              settle_timeout: float = 420, seed: int = 7, explain_sample: int = 400, log=print) -> dict:
    report: dict = {"config": {"targets": targets, "checkouts": n, "concurrency": concurrency, "replays": replays,
                               "kill": bool(kill_cmd), "seed": seed}}
    limits = httpx.Limits(max_connections=concurrency + 50, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(timeout=httpx.Timeout(60), limits=limits) as c:
        (await _retry(lambda _i: c.post(f"{payment}/reset"))).raise_for_status()
        reset_key = f"reset-{uuid.uuid4()}"
        seeded = (await _retry(lambda i: c.post(f"{targets[i % len(targets)]}/admin/reset",
                                                json={"scenario": "flash_sale", "seed": 42},
                                                headers={"Idempotency-Key": reset_key}))).json()
        report["seed"] = seeded
        log(f"seeded: {seeded}")
        orders = build_orders(n, 50, seed)
        results: dict[str, tuple[int, dict] | None] = {}
        sem = asyncio.Semaphore(concurrency)
        sent = 0
        killed = asyncio.Event()
        alive = list(targets)

        async def fire(i: int, o: dict):
            nonlocal sent
            async with sem:
                sent += 1
                for attempt in range(3):  # a client retry with the SAME key is exactly what idempotency is for
                    url = alive[(i + attempt) % len(alive)]
                    try:
                        r = await c.post(f"{url}/checkout", json=o["body"], headers={"Idempotency-Key": o["key"]})
                        if r.status_code == 409 and r.json().get("error") == "REQUEST_STILL_PROCESSING":
                            await asyncio.sleep(1)
                            continue
                        results[o["key"]] = (r.status_code, r.json())
                        return
                    except httpx.HTTPError:
                        await asyncio.sleep(0.5)  # replica died mid-request: retry elsewhere
                results[o["key"]] = None

        invariant_samples = []

        async def sampler():
            while len(results) < n:
                try:
                    inv = await _get_json(c, alive, "/admin/invariants", tries=4)
                    invariant_samples.append(inv["ok"])
                except RuntimeError:
                    pass
                if kill_cmd and not killed.is_set() and sent >= kill_at * n:
                    log(f"chaos: {kill_cmd}")
                    subprocess.run(kill_cmd, shell=True, check=False)
                    alive[:] = targets[:1]
                    killed.set()
                await asyncio.sleep(0.5)

        t0 = time.perf_counter()
        samp = asyncio.create_task(sampler())
        await asyncio.gather(*(fire(i, o) for i, o in enumerate(orders)))
        elapsed = time.perf_counter() - t0
        await samp
        codes: dict[str, int] = {}
        for v in results.values():
            k = str(v[0]) if v else "no_response"
            codes[k] = codes.get(k, 0) + 1
        report["run"] = {"seconds": round(elapsed, 2), "checkouts_per_s": round(n / elapsed, 1), "status_codes": codes,
                         "invariant_samples_during_run": len(invariant_samples),
                         "invariant_failures_during_run": invariant_samples.count(False)}
        log(f"fired {n} checkouts in {elapsed:.1f}s: {codes}")

        if restart_cmd and killed.is_set():
            subprocess.run(restart_cmd, shell=True, check=False)
            alive[:] = targets
            log(f"chaos: restarted ({restart_cmd})")

        # ---- settle: every saga closed, every hold released or consumed
        t_settle = time.perf_counter()
        while True:
            inv = await _get_json(c, alive, "/admin/invariants")
            if inv["open_sagas"] == 0 and inv["totals"]["reserved"] == 0:
                break
            if time.perf_counter() - t_settle > settle_timeout:
                break
            await asyncio.sleep(2)
        report["settle_seconds"] = round(time.perf_counter() - t_settle, 1)
        report["invariants"] = {k: inv[k] for k in ("ok", "totals", "orders_by_state", "open_sagas",
                                                    "confirmed_revenue_minor", "violations")}
        led = (await _retry(lambda _i: c.get(f"{payment}/ledger"))).json()
        confirmed = (await _get_json(c, alive, "/admin/orders?state=CONFIRMED&limit=20000"))["orders"]
        confirmed_ids = {o["order_id"] for o in confirmed}
        report["money"] = {"provider_net_captured_minor": led["net_captured_minor"],
                           "confirmed_revenue_minor": inv["confirmed_revenue_minor"],
                           "provider_by_status": led["by_status"],
                           "charged_keys_equal_confirmed_orders": set(led["charged_keys"]) == confirmed_ids}
        log(f"settled in {report['settle_seconds']}s; invariants ok={inv['ok']}; money "
            f"{led['net_captured_minor']} vs {inv['confirmed_revenue_minor']}")

        # ---- idempotent replays
        before = len((await _get_json(c, alive, "/admin/orders?limit=20000"))["orders"])
        answered = [o for o in orders if results.get(o["key"])]
        sample = random.Random(seed + 1).sample(answered, min(replays, len(answered)))
        mismatches = 0
        rsem = asyncio.Semaphore(100)

        async def replay(i, o):
            nonlocal mismatches
            async with rsem:
                r = await _retry(lambda a: c.post(f"{alive[(i + a) % len(alive)]}/checkout", json=o["body"],
                                                  headers={"Idempotency-Key": o["key"]}))
                if (r.status_code, r.json()) != results[o["key"]]:
                    mismatches += 1
        await asyncio.gather(*(replay(i, o) for i, o in enumerate(sample)))
        after = len((await _get_json(c, alive, "/admin/orders?limit=20000"))["orders"])
        report["replays"] = {"replayed": len(sample), "mismatched_responses": mismatches, "new_orders_created": after - before}
        log(f"replayed {len(sample)} keys: {mismatches} mismatches, {after - before} new orders")

        # ---- allocation quality vs greedy, from the explain API
        g_split = e_split = total = 0
        for o in random.Random(seed + 2).sample(confirmed, min(explain_sample, len(confirmed))):
            ex = await _get_json(c, alive, f"/orders/{o['order_id']}/explain")
            p = ex.get("at_placement") or {}
            if not p.get("greedy_baseline") or not p.get("chosen"):
                continue
            total += 1
            g_split += p["greedy_baseline"]["shipments"] > 1
            e_split += (ex.get("at_allocation") or {}).get("final", p["chosen"])["shipments"] > 1
        report["allocation"] = {"orders_sampled": total,
                                "greedy_split_rate": round(g_split / total, 4) if total else None,
                                "engine_split_rate": round(e_split / total, 4) if total else None}
        log(f"split-shipment rate: engine {report['allocation']['engine_split_rate']} vs greedy "
            f"{report['allocation']['greedy_split_rate']} on {total} confirmed multi-candidate orders")
        metrics = []
        for t in alive:
            try:
                metrics.append((await _retry(lambda _i: c.get(f"{t}/metrics"), tries=2)).json())
            except httpx.HTTPError:
                pass
        report["replica_metrics"] = metrics

    m = report["money"]
    report["verdict"] = {
        "invariants_ok": report["invariants"]["ok"] and report["run"]["invariant_failures_during_run"] == 0,
        "reserved_zero_after_settle": report["invariants"]["totals"]["reserved"] == 0,
        "no_open_sagas": report["invariants"]["open_sagas"] == 0,
        "money_adds_up": m["provider_net_captured_minor"] == m["confirmed_revenue_minor"]
                         and m["charged_keys_equal_confirmed_orders"],
        "replays_identical": report["replays"]["mismatched_responses"] == 0 and report["replays"]["new_orders_created"] == 0,
        "beats_greedy": (report["allocation"]["engine_split_rate"] or 0) <= (report["allocation"]["greedy_split_rate"] or 0),
    }
    report["verdict"]["PASS"] = all(report["verdict"].values())
    return report


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--targets", nargs="+", default=["http://localhost:8001", "http://localhost:8002"])
    ap.add_argument("--payment", default="http://localhost:9000")
    ap.add_argument("-n", "--checkouts", type=int, default=5000)
    ap.add_argument("--concurrency", type=int, default=500)
    ap.add_argument("--replays", type=int, default=500)
    ap.add_argument("--kill-cmd")
    ap.add_argument("--restart-cmd")
    ap.add_argument("--kill-at", type=float, default=0.4, help="fraction of requests sent before the kill")
    ap.add_argument("--settle-timeout", type=float, default=420)
    ap.add_argument("--out", default="harness_report.json")
    a = ap.parse_args()
    rep = asyncio.run(run(a.targets, a.payment, a.checkouts, a.concurrency, a.replays, a.kill_cmd, a.restart_cmd,
                          a.kill_at, a.settle_timeout))
    with open(a.out, "w") as f:
        json.dump(rep, f, indent=2, default=str)
    print(json.dumps(rep["verdict"], indent=2))
    print(f"full report: {a.out}")
    raise SystemExit(0 if rep["verdict"]["PASS"] else 1)


if __name__ == "__main__":
    main()
