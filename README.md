# P1 · Omnichannel Inventory Reservation & Allocation

**Deepjyoti Sarkar · 23BRS1396** · Python 3.12 · FastAPI · asyncpg · PostgreSQL 16 · nginx · Docker Compose

This engine reserves, pays for and allocates every order during a flash sale. It runs as **two stateless replicas**
against one Postgres, and it is built to survive `kill -9` during checkout.

| Guarantee | Mechanism (details in [`docs/DESIGN.md`](docs/DESIGN.md) / [`DESIGN.pdf`](docs/DESIGN.pdf)) |
|---|---|
| Zero oversell across replicas, no global lock | Row lock per (sku, node, shard) + `CHECK (reserved+sold ≤ total−safety)` backstop |
| Holds expire after 5 min with no API call | Sweeper on every replica, `FOR UPDATE SKIP LOCKED`, DB clock |
| Saga with exact undo | Persisted state machine. Every step is one transaction. Compensation: un-allocate → refund → release |
| Payment "unknown" handled correctly | `PAYMENT_UNKNOWN` holds stock → query → void tombstone → release or continue |
| Fewest shipments, then shortest distance | Greedy-seeded branch-and-bound, capped at 20k expansions / 50 ms |
| Idempotent writes, even mid-flight | Key claimed as the first statement of the working transaction; replays wait |
| Crash recovery | Lease + fencing epoch. Any replica (or the restarted one) resumes the saga |

---

## 1. Run it

```bash
docker compose up --build        # postgres, payment mock, seed job, api1, api2, nginx
```

| Endpoint | URL |
|---|---|
| **Dashboard (start here)** | **http://localhost:8080/** — place orders, watch the saga live, run a flash-sale burst, crash a replica |
| Load balancer / API | http://localhost:8080 — interactive API docs at http://localhost:8080/docs |
| Replica 1 / replica 2 (direct) | http://localhost:8001, http://localhost:8002 |
| Payment mock ledger | http://localhost:9000/ledger |
| Postgres | `localhost:55432` (postgres / postgres, db `inventory`) |

The seed job loads the flash-sale catalogue: **5 warehouses + 200 store backrooms, 50 SKUs, 1,220 units
(970 sellable online after store safety stock)**.

### Try it
```bash
# 1) Reserve a cart for 5 minutes (each line is placed on its fulfilment node now)
curl -s -X POST localhost:8080/reservations -H 'Idempotency-Key: cart-1' -H 'Content-Type: application/json' \
  -d '{"lines":[{"sku":"SKU-001","qty":1},{"sku":"SKU-007","qty":1}],"ship_to":{"lat":12.97,"lon":77.59}}'

# 2) Check out that reservation (payment_token: tok_ok | tok_decline | tok_timeout_charged |
#    tok_timeout_lost | tok_timeout_late | tok_random = 15% decline, 5% timeout)
curl -s -X POST localhost:8080/checkout -H 'Idempotency-Key: order-1' -H 'Content-Type: application/json' \
  -d '{"reservation_id":"<id from step 1>","payment_token":"tok_ok"}'

# Or reserve and check out in one call
curl -s -X POST localhost:8080/checkout -H 'Idempotency-Key: order-2' -H 'Content-Type: application/json' \
  -d '{"lines":[{"sku":"SKU-003","qty":1}],"payment_token":"tok_random"}'

curl -s localhost:8080/orders/<order_id>            # state, payment status, shipments
curl -s localhost:8080/orders/<order_id>/events     # ordered, gapless saga log (outbox)
curl -s localhost:8080/orders/<order_id>/explain    # "why this node": search stats, greedy comparison
curl -s 'localhost:8080/allocation/preview?sku=SKU-001:1&sku=SKU-007:1'
curl -s localhost:8080/stock/SKU-001                # per node: total / safety / reserved / sold / available
curl -s localhost:8080/admin/invariants             # ledger vs counters, safety stock, order consistency
```

### Dashboard
**http://localhost:8080/** opens a single-page control room (`app/static/index.html`, plain HTML + JS, no build step)
that only calls the public API:
- **Place an order**: pick SKUs, a payment outcome (approve, decline, three kinds of timeout) and an optional chaos
  fault (kill -9 the serving replica mid-saga); **Replay last request** resends with the same Idempotency-Key.
- **Saga timeline**: the order's numbered events update live, including `SAGA_RESUMED` after a crash, plus the
  allocation explanation (engine vs greedy).
- **Stock by node**: sold / held / free / safety per node, refreshed every 2 s.
- **Flash-sale burst**: fires hundreds of concurrent checkouts from the browser, then verifies no oversell.
- **System state**: invariants, totals, orders by state, and a one-click restock.

### Try it in the browser (no curl needed)
Open **http://localhost:8080/docs**, pick an endpoint, click **Try it out**, fill in **idempotency-key** (any new text
per request), paste a body and click **Execute**. The result appears under **Server response**; the `x-replica`
response header shows which replica served it.

1. **POST /checkout**, key `order-1`, body `{"lines":[{"sku":"SKU-001","qty":1},{"sku":"SKU-002","qty":1}],"payment_token":"tok_ok"}` → **201 CONFIRMED** with its shipments.
2. **GET /orders/{order_id}/events** and **/explain** with the returned `order_id` → the saga log and why each node was chosen.
3. Same key `order-1` again → the identical response, no second order. `tok_decline` → 402; `tok_timeout_charged` → 202, then CONFIRMED a few seconds later; `"qty": 50` → 409.
4. **GET /admin/invariants** → `"ok": true`.

**Everything returns 409 OUT_OF_STOCK?** The harness sells all 970 sellable units, and the database volume keeps that
state across restarts. Restock with **POST /admin/reset**, body `{"scenario":"flash_sale"}`, or start clean with
`docker compose down -v && docker compose up -d`.

### Watch a crash get recovered (fault injection, `FAULT_INJECTION=1` in compose)
```bash
# The replica that serves this kill -9s ITSELF right after the provider approves the charge
curl -s -X POST localhost:8002/checkout -H 'Idempotency-Key: crash-1' -H 'X-Fault: crash_after_payment' \
  -H 'Content-Type: application/json' -d '{"lines":[{"sku":"SKU-004","qty":1}],"payment_token":"tok_ok"}'
# -> connection drops; Docker restarts api2. After the 10 s lease, a replica resumes the saga.
sleep 15
curl -s -X POST localhost:8080/checkout -H 'Idempotency-Key: crash-1' -H 'Content-Type: application/json' \
  -d '{"lines":[{"sku":"SKU-004","qty":1}],"payment_token":"tok_ok"}'      # same key -> 201 CONFIRMED
```
Other fault points: `crash_after_reserve`, `crash_before_payment`, `crash_after_allocation`, `fail_allocation`.
To kill from outside instead: `docker compose kill -s SIGKILL api1`.

### API summary
| Method | Path | Notes |
|---|---|---|
| POST | `/reservations` | 201 hold · 409 `OUT_OF_STOCK` · 422 unknown SKU |
| DELETE | `/reservations/{id}` | Release early (idempotent) |
| POST | `/checkout` | 201 `CONFIRMED` · 202 `PAYMENT_UNKNOWN` · 402 `PAYMENT_DECLINED`/`PAYMENT_FAILED` · 409 `OUT_OF_STOCK`/`RESERVATION_NOT_ACTIVE` · 410 `RESERVATION_EXPIRED` · 500 `FAILED_REFUNDED` |
| GET | `/orders/{id}`, `/orders/{id}/events`, `/orders/{id}/explain`, `/reservations/{id}`, `/stock/{sku}`, `/allocation/preview` | Reads |
| GET | `/admin/invariants`, `/admin/orders`, `/metrics`, `/health` | Ops / harness |
| POST | `/admin/reset` | Reseed a scenario (`flash_sale`, `hot_sku`, or custom `data`) |

**Every write requires `Idempotency-Key`** (400 without it). The same key with a different body returns 422.

---

## 2. Tests (the hard core, not the happy path)

```bash
docker compose --profile test run --rm tests      # 32 tests, about 80 s; starts its own 2 replicas + payment mock
```
The tests run **two real replica processes** and kill them with a real `SIGKILL`. TTL and lease are shortened
(3 s / 2 s) through environment variables; the code paths are the same.

| File | What it proves |
|---|---|
| `test_allocator.py` | Branch-and-bound **equals brute force** on 300 random instances (hypothesis). Never worse than greedy. Search bound honoured. Worked example W2 vs W1+S7. Split rate below greedy |
| `test_reservations.py` | Expiry with **no API call**. **Last-unit race, one checkout per replica**, ×15 rounds: exactly one 201 and one 409. 300-request storm never oversells. Safety stock. Hot SKU with 8 shards: exactly 150/150. Concurrent same-key replays hold once |
| `test_checkout_saga.py` | Decline releases exactly what was held. Unknown → charged / never charged / **late charge blocked by void**. Idempotent replay while the first call is running (k-77). Allocation failure → refund + release. **kill -9 at 4 saga points**. Re-optimisation. Gapless event order under load; money matches the provider ledger |
| `test_load_chaos.py` | Scaled Definition of Done: 1,500 concurrent checkouts, **kill -9 of a replica mid-run**, invariants, money, 200 replays |

Locally (Postgres on :5432): `pip install -r requirements.txt && TEST_DATABASE_ADMIN_URL=postgresql://postgres:postgres@localhost:5432/postgres pytest -q`

## 3. Definition-of-Done harness (full size)

```bash
docker compose up -d --build
docker compose --profile harness run --rm harness   # report written to ./reports/harness_report.json
```
The harness fires **5,000 concurrent checkouts across 50 SKUs (~1,200 units)** with random payments. After 40% of
requests it **SIGKILLs the `api2` container** (via the Docker socket), then restarts it. It samples invariants during
the run, waits for every saga to close, checks money, **replays 500 random keys**, and compares split rates against
greedy.

Result recorded in `reports/harness_report.json` (MacBook Pro, everything in Docker on one host):

| Check | Result |
|---|---|
| Outcomes | 5,000 checkouts in 38.5 s: 445× 201 · 33× 202 (unknown, then reconciled) · 77× 402 · 4,445× 409 |
| Units | **all 970 online-sellable units sold, 0 oversold**; the 250 safety-stock units were untouched |
| Invariants (sampled during the run and after) | **OK**. `sold + reserved + available = total` for every cell; no node below safety stock |
| Reserved stock after settle | **0** (no open sagas, well inside the 6-minute bound) |
| Money | Provider net captured **₹3,096,567.00 = confirmed revenue**; charged keys = confirmed orders |
| 500 idempotent replays | **0 mismatches, 0 new orders** |
| Split-shipment rate (same snapshot) | **engine 29.5% vs greedy 45.8%** (an earlier 2-vCPU run: 32.5% vs 47.8%) |

## 4. Hot-SKU benchmark (Level 3)

Run from the host with the stack up (needs `pip install -r requirements.txt`, plus `pgbench` for db mode,
e.g. `brew install libpq` on macOS). Both modes reseed the database.
```bash
python -m bench.hot_sku db   --dsn postgresql://postgres:postgres@localhost:55432/inventory
python -m bench.hot_sku http --targets http://localhost:8001 http://localhost:8002
```
`db` mode runs the engine's exact hold statement through pgbench with 64 clients and a 2 ms in-transaction hold
(standing in for the app round-trips made while the row lock is held):

| Shards K | 1 | 2 | 4 | 8 | 16 |
|---|---|---|---|---|---|
| holds/s | 334 | 628 | 1,176 | **2,064 (6.2×)** | **3,235 (9.7×)** |

**End to end over HTTP on this 2-vCPU box, sharding showed no gain** (about 130–160 req/s for K=1 and K=8). The
Python replicas are CPU-bound at about 4 ms of CPU per reservation, so the row lock is not yet the bottleneck. The gain appears
once the app tier is scaled out, and that is when row-lock hold time dominates. While benchmarking I found and fixed a
bug: `ORDER BY (shard + offset) % 64` almost always chose shard 0.

## 5. Configuration (env)
`HOLD_TTL_SECONDS` 300 · `SAGA_LEASE_SECONDS` 10 · `PAYMENT_TIMEOUT_SECONDS` 2 · `PAYMENT_UNKNOWN_GRACE_SECONDS` 5 ·
`ALLOC_MAX_EXPANSIONS` 20000 · `ALLOC_TIME_BUDGET_MS` 50 · `REOPTIMISE_AT_ALLOCATION` 1 · `RESERVE_SKIP_LOCKED_ATTEMPTS` 1 ·
`FAULT_INJECTION` (on in compose for demos; **turn off in production**) · `DB_POOL_MAX` 40.

## 6. Layout
```
app/            main.py (API) · saga.py (state machine, recovery, sweeper) · inventory.py (holds, locks)
                static/index.html (dashboard)
                allocator.py (B&B, greedy, explain) · idempotency.py · payments.py · seed.py · schema.sql
payment_mock/   provider with decline/timeout/late-capture, void tombstones, ledger
harness/        run_harness.py (DoD run) · docker_ctl.py (kill -9 a compose service)
bench/          hot_sku.py
tests/          pytest suite (see above)
docs/           DESIGN.md / DESIGN.pdf (2 pages) · architecture diagram
```

## 7. Known limits
- **Single Postgres primary.** It is the source of truth and the scaling ceiling. If it is down, writes fail cleanly with no partial state.
- **If both replicas are down, holds do not expire** until one returns. Correctness holds, availability does not.
- **If the payment provider is down for a long time, stock stays held** (backoff ≤ 30 s, no cap on total hold time).
- A saga resumed **before the charge was sent** is voided rather than charged (the shopper's session is gone). That is a deliberate choice.
- **Shard count is static per SKU**; hot SKUs are not detected automatically. Sharding speeds up locking but not app CPU (see §4).
- Allocation compares **haversine km**, not carrier cost or SLA; there is no partial fulfilment or backorder.
- The payment mock keeps its ledger **in memory**; recreating its container resets it.
- **Throughput was measured on 2 vCPUs** shared by everything (about 50–60 checkouts/s with 90% sold out); the numbers are not tuned.

## 8. With another week
1. **Admission control at the edge.** A per-SKU "sold out" cache and a token bucket so the 90% of requests that will be 409 never reach Postgres.
2. **Adaptive hot-SKU sharding.** Promote a (sku, node) to K shards when lock wait time crosses a threshold, and merge back after the sale.
3. **Outbox publisher** (`LISTEN/NOTIFY` → Kafka) with per-order partition keys, so downstream WMS and email get ordered events.
4. **Postgres HA** (Patroni or a managed service) with sagas tolerant to failover. Read replicas for `/stock` and `/explain`.
5. **Allocation:** carrier-cost and SLA-aware objective, an ILP (OR-Tools) for large baskets, a priority queue for back-to-back flash sales.
6. **Observability:** Prometheus histograms (lock wait, saga step latency, unknown-payment age) and OpenTelemetry traces across the saga.
7. **Property-based chaos:** randomised kill points + Jepsen-style history checking of the order event log.
