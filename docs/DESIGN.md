# P1 · Omnichannel Inventory Reservation & Allocation — Design

**Deepjyoti Sarkar · 23BRS1396**

## 1. Assumptions
- **Postgres is the single source of truth.** Replicas are stateless; Postgres HA (managed failover) is out of scope.
- Stock per (SKU, node) is fixed for the sale window. Safety stock protects walk-in store sales, so online orders can only use `total − safety`.
- **Shipment = one node.** Distance is the haversine distance from the ship-to point to the node, counted once per shipment. Objective: **(fewest shipments, then shortest total km)**, compared lexicographically.
- The payment provider is idempotent per key and supports **query, void and refund** (Stripe/Razorpay-style). The key is the `order_id`. Money is integer paise.
- `POST /checkout` accepts a `reservation_id` **or** inline `lines` (reserve and checkout in one call; this is what the harness fires).

## 2. Components
![](architecture.png)

## 3. Data model (Postgres)
| Table | Purpose / key columns |
|---|---|
| `stock_shard` | (sku, node, shard): `total, safety, reserved, sold`; **`CHECK (reserved+sold ≤ max(total−safety,0))`** |
| `reservations` + `reservation_lines` | Cart hold, `status ACTIVE→CONFIRMED→CONSUMED / RELEASED / EXPIRED`, `expires_at` (DB clock). Lines = the hold ledger per shard |
| `orders` | **The persisted saga**: `state, payment_status, lease_owner, lease_until, lease_epoch, next_attempt_at, failure_state, explain` |
| `allocation_lines` | Units actually sold per order and shard (the sales ledger) |
| `order_events` | Transactional outbox. `UNIQUE(order_id, seq)`, gapless per order |
| `idempotency_keys` | (scope, key): `request_hash, status_code, response`; NULL status means "first call still running" |

**Invariant**, checked in one snapshot by `GET /admin/invariants`: per shard, `reserved = Σ live holds` and `sold = Σ allocations`, so `sold + reserved + available = total`.

## 4. Consistency model: zero oversell without a global lock
- **The unit of locking is one stock row (sku, node, shard).** A hold is `SELECT … FOR UPDATE` on that row, then `UPDATE reserved += q`, in the same transaction as the reservation row. Two carts contend only if they want the same SKU at the same node. READ COMMITTED is enough because Postgres re-checks the `WHERE free > 0` after waiting for the lock. The **CHECK constraint is the backstop**: even a buggy path aborts rather than oversells.
- **Rejected alternatives.** SERIALIZABLE causes abort storms on a flash-sale hot row. Redis counters would create a second source of truth that diverges on a crash between Redis and Postgres. A global inventory lock would serialise all 50 SKUs.
- **No deadlocks by construction.** Paths that must succeed (release, consume, the final reserve attempt) take locks in global `(sku, node, shard)` order. Opportunistic paths (the first reserve attempt, re-optimisation) use `SKIP LOCKED`/`NOWAIT` and never wait, so they cannot join a wait cycle. Residual 40P01/40001 errors are retried with jitter.
- **Hot SKU (Level 3): sharded counters.** A hot (sku, node) cell is split into K rows, with total and safety floor-split the same way, so `Σ cap = total − safety` exactly. Shoppers pick a random shard with `SKIP LOCKED`, and a line can span shards of the same node (still one shipment). Measured with pgbench on the real hold statement plus 2 ms lock hold: **K=1: 334/s → K=8: 2,064/s (6.2×) → K=16: 3,235/s (9.7×)**. A queue per SKU was rejected because it adds a second ordering system and latency.
- **Expiry without an API call.** Every replica runs a sweeper: `UPDATE … SET status='EXPIRED' WHERE id = (SELECT … expires_at ≤ now() FOR UPDATE SKIP LOCKED LIMIT 1)`, then releases the holds in the same transaction. Using the DB clock means no replica clock skew. The status CAS means a hold can never be released twice, and a hold claimed by checkout (CONFIRMED) is owned by the saga, not the sweeper.
- **Idempotency.** The key is claimed by `INSERT … ON CONFLICT DO NOTHING` as the **first statement of the transaction that does the work**. A concurrent duplicate blocks on the unique index until the first transaction commits, then reads the stored response. For checkout (which spans a payment call), replays poll. If the original owner died, a replay derives the response from the persisted order state (first writer wins via `WHERE status_code IS NULL`). Same key with a different body returns 422.

## 5. Allocation: set cover, solved better than greedy, with a bounded cost
The problem is weighted set multicover (NP-hard). I use **anytime branch-and-bound** seeded with two incumbents (nearest-per-line greedy and max-cover greedy), so the result is **never worse than greedy**. It branches on the uncovered SKU with the fewest candidate nodes. Bounds: the shipment lower bound is the minimum number of nodes whose largest free quantities cover the remaining need; the distance lower bound adds the k nearest unused nodes. Visited node-sets are memoised. **Cost cap: 20,000 expansions or 50 ms**; the response reports `proven_optimal`. On 300 random instances it matches brute force exactly (hypothesis test). Search p99 in the harness is about 0.2 ms. Split-shipment rate: **generated set 99% → 61%; live 5,000-checkout harness 46–48% → 30–33%**. At allocation time the plan is **re-optimised** over free stock plus the order's own holds. This runs inside a savepoint with NOWAIT locks, so it can only improve the plan and never block. `GET /orders/{id}/explain` shows why each node was chosen, rejected candidates, search stats and the greedy comparison.

## 6. Saga and crash recovery
`PENDING → RESERVED → PAYMENT_PENDING → PAID → ALLOCATED → CONFIRMED`. Failures go through `COMPENSATING(target)`, which undoes in reverse: un-allocate → refund → release holds. Each undo is idempotent and guarded.

- **What is persisted.** The order row is the saga. Every step is *one transaction*: a guarded transition (`WHERE state=$expected AND lease_epoch=$mine`), its inventory effect, and its outbox event. The only non-transactional step, the charge, is bracketed by a **write-ahead `PAYMENT_PENDING`** record.
- **Who resumes.** The replica holding the lease (10 s, renewed on each step) drives the saga. After a `kill -9` the lease lapses and **any replica's recovery loop** (`FOR UPDATE SKIP LOCKED`), including the restarted one, claims it and increments `lease_epoch` (a fencing token). If the old owner was only slow, its next guarded UPDATE matches 0 rows and it stops. At most one writer per order.
- **Payment "unknown"** is a state, not a guess: `PAYMENT_UNKNOWN` keeps the stock held and never confirms. The API answers 202. The reconciler queries the provider. CHARGED → continue to allocation. DECLINED → compensate. NOT_FOUND after a 5 s grace → **void** (a tombstone, so a late-arriving charge can never land) → release. If the void reports CHARGED, the charge won the race and we ship.

## 7. Failure modes
| Failure | Handling |
|---|---|
| kill -9 after charge, before it is recorded | State stays `PAYMENT_PENDING`. Recovery queries the provider, finds CHARGED, allocates and confirms. Tested. |
| kill -9 before the charge was sent | Recovery: NOT_FOUND → grace → void → holds released. No leaked reservation. Tested. |
| kill -9 after reserve / after allocate | Resumed forward; allocation happens exactly once (guarded transition). Tested. |
| Late capture after a timeout | Void tombstone blocks it; the ledger shows no money for a failed order. Tested. |
| Declined / allocation fails after charge | Compensation: refund + release. Stock returns to its prior level. Tested. |
| Retry while the first call is running | Blocks on the unique key, then returns the same order and status. nginx retries POSTs on the other replica. |
| Payment provider down | Sagas back off (≤ 30 s) and hold stock. Postgres down → 5xx with no partial state; sagas resume afterwards. |
| Both replicas down | Holds don't expire until a replica returns. Availability is lost, never correctness. |

## 8. Left out on purpose
Postgres HA / multi-region; authn/z; real carrier costs (km is the proxy); partial fulfilment and backorders; restock and store-POS sale APIs; per-customer purchase limits; an outbox *publisher* to Kafka (the table exists and is ordered; consumers read `/orders/{id}/events`); durable storage for the payment mock (in-memory); automatic hot-SKU detection (K is configured per SKU).
