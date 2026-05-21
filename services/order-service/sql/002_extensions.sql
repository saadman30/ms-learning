ALTER TABLE processed_events
  ADD COLUMN IF NOT EXISTS event_version INTEGER NOT NULL DEFAULT 1;

CREATE INDEX IF NOT EXISTS idx_orders_stuck
  ON orders (updated_at)
  WHERE status IN ('PENDING', 'INVENTORY_REQUESTED');
