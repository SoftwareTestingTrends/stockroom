-- Stockroom's system of record. `stockroom seed` drops and recreates everything here.

DROP TABLE IF EXISTS order_items, orders, flash_sales, customers, products CASCADE;

CREATE TABLE products (
    id           serial PRIMARY KEY,
    sku          text NOT NULL UNIQUE,
    name         text NOT NULL,
    description  text NOT NULL,
    price_cents  integer NOT NULL CHECK (price_cents > 0),
    -- Units left. Checkout lowers it. There's deliberately no CHECK (stock >= 0):
    -- a negative count is the evidence that the store sold more than it had.
    stock        integer NOT NULL
);

-- A flash sale offers a fixed number of units. Checkout counts the units already
-- ordered (not cancelled) to decide whether any are left.
CREATE TABLE flash_sales (
    product_id          integer PRIMARY KEY REFERENCES products(id),
    quantity            integer NOT NULL CHECK (quantity > 0),
    per_customer_limit  integer NOT NULL CHECK (per_customer_limit > 0)
);

CREATE TABLE customers (
    id        serial PRIMARY KEY,
    email     text NOT NULL UNIQUE,
    name      text NOT NULL,
    city      text NOT NULL,
    province  text NOT NULL
);

CREATE TABLE orders (
    id           serial PRIMARY KEY,
    customer_id  integer NOT NULL REFERENCES customers(id),
    status       text NOT NULL CHECK (status IN ('pending_payment', 'paid', 'payment_failed')),
    total_cents  integer NOT NULL,
    charge_id    text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    paid_at      timestamptz
);

CREATE TABLE order_items (
    order_id     integer NOT NULL REFERENCES orders(id),
    product_id   integer NOT NULL REFERENCES products(id),
    quantity     integer NOT NULL CHECK (quantity > 0),
    price_cents  integer NOT NULL,
    PRIMARY KEY (order_id, product_id)
);

CREATE INDEX orders_by_customer ON orders (customer_id, created_at DESC);
