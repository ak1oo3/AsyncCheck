CREATE TABLE IF NOT EXISTS orders (
  id             UUID PRIMARY KEY,
  customer_id    TEXT        NOT NULL,
  status         TEXT        NOT NULL,
  total_cents    INTEGER     NOT NULL CHECK (total_cents >= 0),
  currency       TEXT        NOT NULL DEFAULT 'USD',
  simulate       TEXT,
  failure_reason TEXT,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_status_idx ON orders (status);
CREATE INDEX IF NOT EXISTS orders_customer_idx ON orders (customer_id, created_at DESC);

CREATE TABLE IF NOT EXISTS order_items (
  order_id         UUID    NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
  sku              TEXT    NOT NULL,
  quantity         INTEGER NOT NULL CHECK (quantity > 0),
  unit_price_cents INTEGER NOT NULL CHECK (unit_price_cents >= 0),
  PRIMARY KEY (order_id, sku)
);

-- One row per saga step. `seq` gives compensation its reverse order; `detail`
-- carries whatever a compensating command will need later (e.g. the payment
-- reference required to issue a refund).
CREATE TABLE IF NOT EXISTS saga_steps (
  order_id   UUID        NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
  step       TEXT        NOT NULL,
  seq        INTEGER     NOT NULL,
  status     TEXT        NOT NULL DEFAULT 'PENDING',
  detail     JSONB       NOT NULL DEFAULT '{}'::jsonb,
  started_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (order_id, step)
);

-- Client-supplied Idempotency-Key: a retried POST /orders returns the original
-- order instead of starting a second saga.
CREATE TABLE IF NOT EXISTS api_idempotency (
  key        TEXT PRIMARY KEY,
  order_id   UUID        NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
