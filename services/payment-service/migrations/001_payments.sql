CREATE TABLE IF NOT EXISTS payments (
  order_id      UUID PRIMARY KEY,
  customer_id   TEXT        NOT NULL,
  amount_cents  INTEGER     NOT NULL,
  currency      TEXT        NOT NULL DEFAULT 'USD',
  status        TEXT        NOT NULL,
  provider_ref  TEXT,
  failure_code  TEXT,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS payments_status_idx ON payments (status);

CREATE TABLE IF NOT EXISTS refunds (
  id           BIGSERIAL PRIMARY KEY,
  order_id     UUID        NOT NULL,
  amount_cents INTEGER     NOT NULL,
  provider_ref TEXT,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (order_id)
);
