CREATE TABLE payment_events (
    id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    order_id BIGINT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    amount INTEGER NOT NULL CHECK (amount >= 0),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX payment_events_order_id_idx ON payment_events (order_id);
