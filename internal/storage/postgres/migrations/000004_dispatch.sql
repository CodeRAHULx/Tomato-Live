ALTER TABLE orders
    ADD COLUMN pickup_lat DOUBLE PRECISION,
    ADD COLUMN pickup_lng DOUBLE PRECISION,
    ADD COLUMN dispatch_round INTEGER NOT NULL DEFAULT 1 CHECK (dispatch_round >= 1);

ALTER TABLE orders
    ADD CONSTRAINT orders_pickup_coords_pair CHECK (
        (pickup_lat IS NULL AND pickup_lng IS NULL) OR
        (pickup_lat IS NOT NULL AND pickup_lng IS NOT NULL AND
         pickup_lat BETWEEN -90 AND 90 AND pickup_lng BETWEEN -180 AND 180)
    );

CREATE INDEX orders_rider_active_idx
    ON orders (rider_id)
    WHERE rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP');

CREATE INDEX orders_ready_unassigned_idx
    ON orders (id)
    WHERE status = 'READY' AND rider_id IS NULL;

CREATE TABLE restaurant_locations (
    restaurant_id BIGINT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    lat DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lng DOUBLE PRECISION NOT NULL CHECK (lng BETWEEN -180 AND 180),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE dispatch_offers (
    id BIGSERIAL PRIMARY KEY,
    order_id BIGINT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    dispatch_round INTEGER NOT NULL CHECK (dispatch_round >= 1),
    rider_id BIGINT NOT NULL REFERENCES riders(user_id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'DECLINED', 'EXPIRED', 'CANCELLED')),
    distance_km DOUBLE PRECISION NOT NULL CHECK (distance_km >= 0),
    offered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    responded_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX dispatch_offers_one_pending_per_order
    ON dispatch_offers (order_id)
    WHERE status = 'PENDING';

CREATE UNIQUE INDEX dispatch_offers_one_accepted_per_order
    ON dispatch_offers (order_id)
    WHERE status = 'ACCEPTED';

CREATE UNIQUE INDEX dispatch_offers_order_round_rider_unique
    ON dispatch_offers (order_id, dispatch_round, rider_id);

CREATE INDEX dispatch_offers_pending_expires_idx
    ON dispatch_offers (expires_at)
    WHERE status = 'PENDING';

CREATE INDEX dispatch_offers_rider_status_idx
    ON dispatch_offers (rider_id, status, offered_at DESC);
