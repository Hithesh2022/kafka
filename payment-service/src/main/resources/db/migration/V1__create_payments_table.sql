CREATE TABLE payments (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id        VARCHAR(255) NOT NULL,
    customer_id     VARCHAR(255) NOT NULL,
    amount          DECIMAL(12,2) NOT NULL,
    transaction_id  VARCHAR(255),
    status          VARCHAR(50)  NOT NULL,
    failure_reason  TEXT,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_payments_order_id ON payments(order_id);
