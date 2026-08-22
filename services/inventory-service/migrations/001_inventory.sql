CREATE TABLE IF NOT EXISTS products (
  sku         TEXT PRIMARY KEY,
  name        TEXT        NOT NULL,
  price_cents INTEGER     NOT NULL DEFAULT 0,
  on_hand     INTEGER     NOT NULL CHECK (on_hand >= 0),
  reserved    INTEGER     NOT NULL DEFAULT 0 CHECK (reserved >= 0),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS reservations (
  order_id    UUID        NOT NULL,
  sku         TEXT        NOT NULL REFERENCES products (sku),
  quantity    INTEGER     NOT NULL CHECK (quantity > 0),
  status      TEXT        NOT NULL DEFAULT 'RESERVED',
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  released_at TIMESTAMPTZ,
  PRIMARY KEY (order_id, sku)
);
CREATE INDEX IF NOT EXISTS reservations_status_idx ON reservations (status);

INSERT INTO products (sku, name, price_cents, on_hand) VALUES
  ('SKU-KEYBOARD', 'Mechanical Keyboard', 12900, 500),
  ('SKU-MOUSE',    'Wireless Mouse',       4900, 500),
  ('SKU-MONITOR',  '27" 4K Monitor',      39900, 250),
  ('SKU-DESK',     'Standing Desk',       59900, 100),
  ('SKU-CABLE',    'USB-C Cable',          1900, 1000),
  ('SKU-RARE',     'Limited Edition Dock', 24900, 2)
ON CONFLICT (sku) DO NOTHING;
