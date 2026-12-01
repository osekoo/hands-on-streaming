-- An immutable order ledger and a materialized revenue view maintained atomically.
CREATE TABLE IF NOT EXISTS final_orders (
  run_id text NOT NULL,
  order_id text NOT NULL,
  store_id text NOT NULL,
  event_time timestamptz NOT NULL,
  amount_cents bigint NOT NULL CHECK (amount_cents > 0),
  PRIMARY KEY (run_id, order_id)
);
CREATE TABLE IF NOT EXISTS final_revenue (
  run_id text NOT NULL,
  store_id text NOT NULL,
  window_start timestamptz NOT NULL,
  revenue_cents bigint NOT NULL,
  order_count bigint NOT NULL,
  PRIMARY KEY (run_id, store_id, window_start)
);
