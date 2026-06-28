CREATE TABLE inventory (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id   VARCHAR(255) NOT NULL UNIQUE,
    stock        INTEGER      NOT NULL DEFAULT 0 CHECK (stock >= 0),
    reserved     INTEGER      NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    updated_at   TIMESTAMP    NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_inventory_product_id ON inventory(product_id);

-- Seed some products
INSERT INTO inventory (product_id, stock) VALUES
    ('prod-abc', 100),
    ('prod-xyz', 50),
    ('prod-001', 200),
    ('prod-002', 0);
