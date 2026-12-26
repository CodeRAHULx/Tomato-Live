CREATE TABLE users (
    id BIGSERIAL PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX users_email_case_insensitive_unique ON users (lower(email));

CREATE TABLE riders (
    user_id BIGINT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    capacity INTEGER NOT NULL DEFAULT 2 CHECK (capacity > 0)
);
