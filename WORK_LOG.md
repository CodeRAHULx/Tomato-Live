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

