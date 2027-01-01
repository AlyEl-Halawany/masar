-- Demo catalogue so the platform can be run end to end without an ERP behind it. In a real
-- deployment stock lives in the system that owns it and this table would be a projection.
INSERT INTO inventory (sku, available) VALUES
    ('SKU-DOCK', 25),
    ('SKU-HEADSET', 60),
    ('SKU-KEYBOARD', 120),
    ('SKU-MONITOR', 40),
    ('SKU-MOUSE', 200);
