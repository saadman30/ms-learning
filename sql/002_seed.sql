-- Seed inventory (idempotent: only insert if table is empty)

INSERT INTO inventory (product_name, stock)
SELECT v.product_name, v.stock
FROM (VALUES
  ('Widget A', 100),
  ('Widget B', 100),
  ('Gadget C', 100),
  ('Tool D', 50),
  ('Part E', 25)
) AS v(product_name, stock)
WHERE NOT EXISTS (SELECT 1 FROM inventory LIMIT 1);
