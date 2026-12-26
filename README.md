# Tomato Live API

A Go HTTP service for restaurant order management. PostgreSQL is the system of
record; the API process is stateless and can be replicated behind a load
balancer.

## Architecture

### High-level design

```text
Client -> TLS-terminating ingress/load balancer -> Tomato API -> PostgreSQL
                                                /healthz   /readyz
```

- The API owns HTTP validation, order lifecycle rules, and JSON error responses.
- PostgreSQL owns durable orders and idempotency records.
- Database migrations are versioned, embedded in the binary, and serialized
  with a PostgreSQL advisory lock at startup.
- The API is stateless; multiple instances share order and idempotency state
  through PostgreSQL.

### Low-level design

- `cmd/api` loads and validates environment configuration, opens the bounded
  database pool, migrates the schema, and manages graceful HTTP shutdown.
- `internal/httpapi` exposes health, readiness, and order endpoints; request
  bodies are limited to 1 MiB and reject unknown fields and trailing JSON.
- `internal/orders` defines the order model, lifecycle, validation, and
  repository contract. Updates use an expected status to prevent concurrent
  requests from overwriting a newer lifecycle transition.
- `internal/storage/postgres` implements the repository. Creation and
  idempotency-key recording run in one transaction.

## API

Order endpoints are available at both `/orders` and `/api/orders`.

| Method | Path | Behavior |
| --- | --- | --- |
| `GET` | `/healthz` | Liveness; does not depend on the database |
| `GET` | `/readyz` | Readiness; returns `503` if PostgreSQL is unavailable |
| `POST` | `/api/auth/register` | Register a customer, restaurant, or rider |
| `POST` | `/api/auth/login` | Verify credentials and return a 24-hour HS256 JWT |
| `POST` | `/api/eval/actors` | When `ENABLE_EVAL=true`, create real test actors and return JWTs |
| `POST` | `/orders` | Create an order; requires `Idempotency-Key` and a customer |
| `GET` | `/orders` | List orders, default 50 and maximum 100 per page |
| `GET` | `/orders/{id}` | Get an order |
| `PATCH` / `PUT` | `/orders/{id}` | Update customer and/or advance order status |
| `DELETE` | `/orders/{id}` | Delete an order |

List pages are ordered by ID. Pass `after_id` and optionally `limit` to fetch
the next page. When another page exists, `X-Next-Cursor` contains the last ID in
the current page.

Statuses advance `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`.
Cancellation is only permitted from `PLACED`. Invalid transitions return
`409 Conflict`; an idempotency key reused with different create data also
returns `409`.

Example:

```sh
curl -i -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: checkout-123" \
  -d '{"customer":"Alex"}'
```

## Local development

Requirements: Go 1.24+ and Docker Compose.

Copy `.env.example` to `.env`, then set `POSTGRES_PASSWORD` and `JWT_SECRET`.
Use URL-safe characters for the database password because Compose embeds it in
`DATABASE_URL`. Use a randomly generated JWT secret of at least 32 bytes; do not commit `.env`.
`ADMIN_EMAIL` and `ADMIN_PASSWORD` must either both be empty or both be set.

```sh
docker compose up --build
curl http://localhost:8080/readyz
```

The Compose PostgreSQL password is for local development only. Do not reuse it
outside a developer workstation. The database is persisted in the
`postgres-data` volume.

Run checks locally:

```sh
go test ./...
go test -race ./...
go vet ./...
go build ./...
```

The PostgreSQL repository integration test is skipped unless
`POSTGRES_TEST_URL` points to a dedicated test database. CI provisions an
isolated PostgreSQL service and runs it with the rest of the suite.

## Production deployment

Build the container with `docker build -t tomato-live .`. Provide
`DATABASE_URL` from the deployment secret manager and optionally `TOMATO_ADDR`
(default `:8080`). Production is the default environment and requires
`sslmode=verify-full` in `DATABASE_URL`. Use a managed PostgreSQL service with
TLS verification, backups, monitoring, and a dedicated application
database/user. The database user needs permission to apply the versioned
migrations at startup.

Terminate external TLS at a trusted ingress, expose `/readyz` as the readiness
probe and `/healthz` as the liveness probe, and set resource limits and
replica counts for the runtime. Do not expose the service directly to the
public internet until an authentication/authorization policy is provided by
the application or a trusted gateway. No user identity or access-control
requirements have been defined yet, so this service does not invent one.

Idempotency records are retained indefinitely to avoid silently reusing a key
and creating a duplicate order. Define a retention policy before enabling
automated cleanup.

The configured admin is seeded at startup only when both `ADMIN_EMAIL` and
`ADMIN_PASSWORD` are set. Public admin registration is rejected. The login JWT
contains the user ID and role and expires after 24 hours.

**The order routes are not protected by authentication middleware yet.** Do not
expose the service publicly until the authorization middleware and ownership
checks are implemented and applied to protected routes.
