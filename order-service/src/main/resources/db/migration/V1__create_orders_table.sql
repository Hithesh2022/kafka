CREATE TYPE order_status AS ENUM (
    'PENDING','PAYMENT_COMPLETED','PAYMENT_FAILED',
    'INVENTORY_RESERVED','INVENTORY_FAILED','COMPLETED','CANCELLED'
);

CREATE TABLE orders (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id   VARCHAR(100)   NOT NULL,
    product_id    VARCHAR(100)   NOT NULL,
    quantity      INTEGER        NOT NULL CHECK (quantity > 0),
    total_amount  DECIMAL(12,2)  NOT NULL CHECK (total_amount > 0),
    status        order_status   NOT NULL DEFAULT 'PENDING',
    created_at    TIMESTAMP      NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMP      NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_orders_customer_id ON orders(customer_id);
CREATE INDEX idx_orders_status ON orders(status);
