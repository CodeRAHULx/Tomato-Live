-- Existing orders cannot be linked reliably to authenticated users or
-- restaurants: the original schema stored only a free-form customer string.
-- Keep those historical rows with NULL ownership fields; new API writes will
-- provide both IDs. Items and total have safe defaults for legacy rows.
ALTER TABLE orders
    ADD COLUMN customer_id BIGINT REFERENCES users(id),
    ADD COLUMN restaurant_id BIGINT REFERENCES users(id),
    ADD COLUMN rider_id BIGINT REFERENCES users(id),
    ADD COLUMN items JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN total INTEGER NOT NULL DEFAULT 0 CHECK (total >= 0),
    ADD COLUMN paid_at TIMESTAMPTZ;

-- Older idempotency records have no customer identity or request body hash.
-- Retain them as legacy rows with NULL values, while allowing new keys to be
-- unique within each customer account.
ALTER TABLE idempotency_keys
    ADD COLUMN customer_id BIGINT REFERENCES users(id),
    ADD COLUMN request_hash BYTEA;

ALTER TABLE idempotency_keys DROP CONSTRAINT idempotency_keys_pkey;
ALTER TABLE idempotency_keys
    ADD CONSTRAINT idempotency_keys_customer_key_unique UNIQUE (customer_id, key);
