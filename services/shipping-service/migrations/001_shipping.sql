CREATE TABLE IF NOT EXISTS shipments (
  order_id     UUID PRIMARY KEY,
  carrier      TEXT        NOT NULL,
  tracking_no  TEXT,
  status       TEXT        NOT NULL,
  address      JSONB       NOT NULL DEFAULT '{}'::jsonb,
  failure_code TEXT,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS shipments_status_idx ON shipments (status);
