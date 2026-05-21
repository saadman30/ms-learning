INSERT INTO inventory (id, product_name, stock)
VALUES (1, 'Learning Widget', 100)
ON CONFLICT (id) DO NOTHING;

SELECT setval('inventory_id_seq', GREATEST((SELECT MAX(id) FROM inventory), 1));
