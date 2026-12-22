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

