CREATE TABLE IF NOT EXISTS revenue_windows (
  run_id text NOT NULL,
  store_id text NOT NULL,
  window_start timestamptz NOT NULL,
  window_end timestamptz NOT NULL,
  revenue_cents bigint NOT NULL,
  order_count bigint NOT NULL,
  PRIMARY KEY (run_id, store_id, window_start)
);
CREATE TABLE IF NOT EXISTS processed_batches (
  run_id text NOT NULL,
  batch_id bigint NOT NULL,
  PRIMARY KEY (run_id, batch_id)
);
