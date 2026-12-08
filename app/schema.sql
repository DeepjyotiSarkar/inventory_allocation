-- Inventory reservation & allocation engine — schema.
-- Applied idempotently at start-up under a Postgres advisory lock (see app/db.py).
-- All time comparisons use the database clock (now()), never a replica clock.

CREATE TABLE IF NOT EXISTS nodes (
    node_id TEXT PRIMARY KEY,
    kind    TEXT NOT NULL CHECK (kind IN ('WAREHOUSE', 'STORE')),
    lat     DOUBLE PRECISION NOT NULL,
    lon     DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS skus (
    sku         TEXT PRIMARY KEY,
    price_minor BIGINT NOT NULL CHECK (price_minor >= 0)      -- money in paise, never floats
);

-- One logical (sku, node) stock cell is split into 1..K physical shards.
-- K = 1 for normal SKUs; hot SKUs get K > 1 so concurrent reservations lock
-- different rows (Level 3: hot-SKU handling). Safety stock is split across
-- shards with the same floor-split as total, so sum(cap) == max(total - safety, 0).
CREATE TABLE IF NOT EXISTS stock_shard (
    sku      TEXT     NOT NULL REFERENCES skus (sku),
    node_id  TEXT     NOT NULL REFERENCES nodes (node_id),
    shard    SMALLINT NOT NULL CHECK (shard >= 0),
    total    INT      NOT NULL CHECK (total >= 0),             -- initial on-hand units (immutable)
    safety   INT      NOT NULL DEFAULT 0 CHECK (safety >= 0),  -- not sellable online
    cap      INT GENERATED ALWAYS AS (GREATEST(total - safety, 0)) STORED,  -- online-sellable ceiling
    reserved INT      NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    sold     INT      NOT NULL DEFAULT 0 CHECK (sold >= 0),
    PRIMARY KEY (sku, node_id, shard),
    -- Last line of defence: even a buggy code path cannot oversell or dip into safety stock.
    CONSTRAINT never_oversell CHECK (reserved + sold <= GREATEST(total - safety, 0))
) WITH (fillfactor = 70);   -- leave room for HOT updates on this very write-heavy table

CREATE TABLE IF NOT EXISTS reservations (
    reservation_id UUID PRIMARY KEY,
    status         TEXT NOT NULL CHECK (status IN ('ACTIVE', 'CONFIRMED', 'CONSUMED', 'RELEASED', 'EXPIRED')),
    ship_lat       DOUBLE PRECISION NOT NULL,
    ship_lon       DOUBLE PRECISION NOT NULL,
    order_id       UUID,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at     TIMESTAMPTZ NOT NULL,
    closed_at      TIMESTAMPTZ,
    plan           JSONB          -- allocation explanation at placement time
);
CREATE INDEX IF NOT EXISTS reservations_active_expiry
    ON reservations (expires_at) WHERE status = 'ACTIVE';

-- The hold ledger. stock_shard.reserved must always equal the sum of lines whose
-- reservation is ACTIVE or CONFIRMED (checked by /admin/invariants).
CREATE TABLE IF NOT EXISTS reservation_lines (
    reservation_id UUID     NOT NULL REFERENCES reservations (reservation_id),
    sku            TEXT     NOT NULL,
    node_id        TEXT     NOT NULL,
    shard          SMALLINT NOT NULL,
    qty            INT      NOT NULL CHECK (qty > 0),
    PRIMARY KEY (reservation_id, sku, node_id, shard)
);

-- An order row IS the persisted saga. lease_* give single-owner execution with fencing.
CREATE TABLE IF NOT EXISTS orders (
    order_id           UUID PRIMARY KEY,
    idempotency_key    TEXT NOT NULL UNIQUE,
    request            JSONB NOT NULL,
    reservation_id     UUID UNIQUE REFERENCES reservations (reservation_id),
    state              TEXT NOT NULL,
    failure_state      TEXT,                 -- target terminal state while COMPENSATING
    error_code         TEXT,
    amount_minor       BIGINT,
    payment_token      TEXT NOT NULL,
    payment_status     TEXT NOT NULL DEFAULT 'NONE'
        CHECK (payment_status IN ('NONE', 'PENDING', 'CHARGED', 'DECLINED', 'UNKNOWN', 'VOIDED', 'REFUNDED')),
    payment_started_at TIMESTAMPTZ,
    lease_owner        TEXT,
    lease_until        TIMESTAMPTZ,
    lease_epoch        BIGINT NOT NULL DEFAULT 0,   -- fencing token, +1 on every takeover
    next_attempt_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempts           INT NOT NULL DEFAULT 0,
    event_seq          INT NOT NULL DEFAULT 0,
    explain            JSONB,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_open ON orders (next_attempt_at)
    WHERE state IN ('PENDING', 'RESERVED', 'PAYMENT_PENDING', 'PAYMENT_UNKNOWN', 'PAID', 'ALLOCATED', 'COMPENSATING');

-- Units actually sold per order. stock_shard.sold must equal the sum of these lines.
CREATE TABLE IF NOT EXISTS allocation_lines (
    order_id UUID     NOT NULL REFERENCES orders (order_id),
    sku      TEXT     NOT NULL,
    node_id  TEXT     NOT NULL,
    shard    SMALLINT NOT NULL,
    qty      INT      NOT NULL CHECK (qty > 0),
    PRIMARY KEY (order_id, sku, node_id, shard)
);

-- Transactional outbox: every saga transition writes its event in the same transaction
-- as the state change, with a gapless per-order sequence -> no lost or reordered events.
CREATE TABLE IF NOT EXISTS order_events (
    id         BIGSERIAL PRIMARY KEY,
    order_id   UUID NOT NULL,
    seq        INT  NOT NULL,
    type       TEXT NOT NULL,
    from_state TEXT,
    to_state   TEXT,
    payload    JSONB,
    replica    TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, seq)
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope        TEXT NOT NULL,          -- e.g. 'POST /reservations'
    key          TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status_code  INT,                    -- NULL while the first call is still running
    response     JSONB,
    resource_id  TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (scope, key)
);
