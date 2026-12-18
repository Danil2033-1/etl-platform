CREATE TABLE IF NOT EXISTS products (
    product_id   INT PRIMARY KEY,
    sku          VARCHAR(50) NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    price        DECIMAL(10, 2) NOT NULL,
    in_stock     TINYINT(1) NOT NULL DEFAULT 1,
    updated_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO products (product_id, sku, product_name, price, in_stock, updated_at) VALUES
    (101, 'SKU-001', 'Датчик давления ДД-12', 4500.00, 1, '2026-12-01 08:00:00'),
    (102, 'SKU-002', 'Контроллер связи КС-4', 18900.50, 1, '2026-12-04 12:10:00'),
    (103, 'SKU-003', 'Кабель экранированный 50м', 3200.00, 0, '2026-12-12 16:40:00');