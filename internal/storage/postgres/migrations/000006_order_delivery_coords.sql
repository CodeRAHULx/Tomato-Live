ALTER TABLE orders
    ADD COLUMN delivery_lat DOUBLE PRECISION,
    ADD COLUMN delivery_lng DOUBLE PRECISION;

ALTER TABLE orders
    ADD CONSTRAINT orders_delivery_coords_pair CHECK (
        (delivery_lat IS NULL AND delivery_lng IS NULL) OR
        (delivery_lat IS NOT NULL AND delivery_lng IS NOT NULL AND
         delivery_lat BETWEEN -90 AND 90 AND delivery_lng BETWEEN -180 AND 180)
    );
