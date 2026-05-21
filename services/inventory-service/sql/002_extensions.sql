ALTER TABLE processed_events
  ADD COLUMN IF NOT EXISTS event_version INTEGER NOT NULL DEFAULT 1;

CREATE INDEX IF NOT EXISTS idx_reservations_orphan
  ON reservations (order_id);
