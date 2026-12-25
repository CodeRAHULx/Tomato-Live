# Work Log

## Day 1 — 2026-12-21

- Set up the Go HTTP server and `GET /healthz`.
- Added HTTP timeouts, graceful shutdown, and a health endpoint test.

## Day 2 — 2026-12-22

- Added a JSON error response for unknown routes.
- Added a test for the not-found status and response body.
- Added the order status state machine and transition tests.
- Orders may be cancelled only while `PLACED`; later transitions follow the
  forward lifecycle.

## Day 3 — 2026-12-23

- Added a concurrency-safe in-memory order repository.
- Added JSON create, list, get, update, and delete endpoints under `/orders`.
- Added status transition validation and order not-found responses.
- Added order validation for required identifiers, customer details, and known
  statuses, with repository and model tests.

## Day 4 — 2026-12-24

- Restricted order request bodies to known JSON fields, a single JSON value,
  and a 1 MiB maximum.
- Added request validation tests for unknown fields, trailing values, and
  oversized bodies.
- Added required `Idempotency-Key` handling for order creation, with atomic
  replay and key-conflict checks on the in-memory repository.
- Added tests for missing keys, replays, conflicts, and parallel duplicate
  requests. This in-memory idempotency state does not survive a restart.

## Day 5 — 2026-12-25

- Replaced the production server's in-memory repository with PostgreSQL-backed
  durable storage and a versioned, advisory-locked startup migration.
- Made idempotent order creation transactional and order updates conditional on
  the previously observed status to prevent lost concurrent transitions.
- Added database-aware readiness checks, validated runtime configuration, and
  structured startup logging.
- Added bounded cursor pagination, a non-root hardened container, local
  PostgreSQL Compose setup, CI checks, and architecture/deployment guidance.
- Production deployment still requires an explicit authentication and
  authorization policy; public exposure is not safe until one is provided.

