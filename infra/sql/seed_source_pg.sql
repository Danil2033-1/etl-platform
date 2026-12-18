CREATE TABLE IF NOT EXISTS public.orders (
    order_id      INT PRIMARY KEY,
    customer_name VARCHAR(150) NOT NULL,
    total_amount  NUMERIC(12, 2) NOT NULL,
    status        VARCHAR(50) NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO public.orders (order_id, customer_name, total_amount, status, updated_at) VALUES
    (1, 'ООО Вектор', 15400.50, 'completed', '2026-12-01 10:15:00+00'),
    (2, 'ИП Смирнов А.В.', 8200.00, 'processing', '2026-12-02 14:30:00+00'),
    (3, 'АО СибирьЛогистик', 49900.00, 'completed', '2026-12-05 09:00:00+00'),
    (4, 'ООО ТехноСнаб', 3150.25, 'cancelled', '2026-12-10 18:45:00+00'),
    (5, 'ПАО ТрансСервис', 120000.00, 'completed', '2026-12-15 11:20:00+00')
ON CONFLICT (order_id) DO NOTHING;