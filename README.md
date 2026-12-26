# Tomato Live API

**Live URL:** https://tomato-live-api-lgnh.onrender.com (Swagger UI: https://tomato-live-api-lgnh.onrender.com/docs)

A production Go HTTP backend for restaurant ordering, real-time rider location
ingestion, asynchronous rider dispatch, signed payment webhooks, SSE live
order tracking, and Gemini-grounded customer support.

See [ARCHITECTURE.md](file:///d:/Tomato-Live/ARCHITECTURE.md) for system diagrams,
concurrency invariants, and failure-mode design, and open `/docs` (or
[openapi.yaml](file:///d:/Tomato-Live/openapi.yaml)) for the full OpenAPI 3.1
contract.

## Folder Structure

```text
.
├── cmd/
│   ├── api/            # HTTP API server + embedded migrations + background workers
│   └── simulator/      # Configurable G2 load & moving-rider dispatch simulator
├── internal/
│   ├── auth/           # Registration, bcrypt login, HS256 JWT, RBAC middleware
│   ├── config/         # Environment config parsing & production SSL validation
│   ├── dispatch/       # Bounded async dispatch queue, worker pool, 1s sweeper
│   ├── httpapi/        # Routes, handlers, rate limiter, SSE /track, /docs Swagger UI
│   ├── orders/         # Order domain model, state transitions, idempotency hash
│   ├── riders/         # Redis GEO + ZSET 60s online rider store & cleanup worker
│   ├── storage/
│   │   └── postgres/   # pgx/v5 repository + embedded SQL migrations (000001-000006)
│   ├── support/        # Gemini tool-calling client, template fallback, delay rules
│   └── tracking/       # Single-instance SSE hub & Haversine 20 km/h ETA calculator
├── .github/workflows/  # GitHub Actions CI (go test -race, go vet, go build, docker)
├── Dockerfile          # Multi-stage distroless non-root image
├── compose.yaml        # Local PostgreSQL 17 + Redis 7 + API stack
├── openapi.yaml        # OpenAPI 3.1 specification
├── README.md
└── ARCHITECTURE.md
```

## Technology Stack

- **Language & Runtime**: Go 1.24 (`net/http`, `log/slog`, `database/sql`)
- **Primary Database**: PostgreSQL 16+ (`pgx/v5`, embedded advisory-locked SQL migrations)
- **Geospatial / Online State**: Redis 7+ (`go-redis/v9` `GEOADD` / `GEORADIUS` / `GEOPOS` + sorted-set liveness)
- **Auth & Security**: HS256 JWT (`golang-jwt/jwt/v5`), `bcrypt`, raw-body HMAC-SHA256 webhook verification (`hmac.Equal`)
- **AI Support**: Google Gemini REST API (function calling with read-only server-bound tools + template fallback)

## Feature Implementation Status

| Milestone | Scope | Status |
| --- | --- | --- |
| **M1** | Auth (`register`, `login`, HS256 JWT, RBAC, seeded admin, `POST /api/eval/actors`) | Implemented |
| **M2** | Order lifecycle state machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` & cancellation), idempotency, payment gate | Implemented |
| **M3** | Redis rider GPS ingestion (`POST /api/riders/{id}/location`), 60s online window, nearest lookup, cleanup worker | Implemented |
| **M4** | Asynchronous queue + sweeper dispatch, nearest rider in radius, 30s offer TTL, capacity & single-rider DB invariants | Implemented |
| **M5** | SSE live tracking (`GET /api/orders/{id}/track`), Haversine ETA at 20 km/h, 15s heartbeat, `delivery_lat`/`delivery_lng` | Implemented |
| **M6** | Signed payment webhook (`POST /api/payments/webhook`), raw-body HMAC + 5m skew check, transactional idempotency | Implemented |
| **M7** | AI support (`POST /api/support/ask`) via Gemini read-only tools + fallback, deterministic delay rules (`GET /api/admin/orders/delays`) | Implemented |
| **Bonus** | Fixed-window rate limiting on auth (per IP) and `/api/support/ask` (per user) with `429` + `Retry-After` | Implemented |
| **G2 Sim** | Configurable HTTP load & dispatch simulator (`cmd/simulator`: 100 moving riders, 200+ orders, safety/latency checks) | Implemented |
| **Docs** | Interactive OpenAPI UI at `GET /docs`, spec at `GET /openapi.yaml`, [ARCHITECTURE.md](file:///d:/Tomato-Live/ARCHITECTURE.md) | Implemented |

## API Endpoints & Documentation

- **Interactive Docs**: `GET /docs` (Swagger UI) and `GET /openapi.yaml`
- Order routes are served under both `/api/orders` and `/orders`.

| Method | Path | Auth / Role | Behavior |
| --- | --- | --- | --- |
| `GET` | `/healthz` | Public | Liveness probe |
| `GET` | `/readyz` | Public | Readiness probe (checks PostgreSQL & Redis) |
| `GET` | `/docs` | Public | Interactive OpenAPI documentation |
| `GET` | `/openapi.yaml` | Public | OpenAPI 3.1 YAML specification |
| `POST` | `/api/auth/register` | Public (IP rate-limited) | Register `customer`, `restaurant`, or `rider` |
| `POST` | `/api/auth/login` | Public (IP rate-limited) | Verify credentials, issue 24h HS256 JWT |
| `POST` | `/api/eval/actors` | `ENABLE_EVAL=true` | Create test actors + JWTs (returns `404` when disabled) |
| `POST` | `/api/orders` | `customer` / `admin` JWT | Create order idempotently (`Idempotency-Key` required) |
| `GET` | `/api/orders` | Authenticated | Cursor-paginated list scoped by caller ownership (`X-Next-Cursor`) |
| `GET` | `/api/orders/{id}` | Owner / `admin` JWT | Get order (`id`, `status`, `total`, coordinates, timestamps) |
| `POST` | `/api/orders/{id}/status` | Role & owner JWT | Transition status (`ACCEPTED` requires `paid_at`; `READY` enqueues async dispatch) |
| `PATCH` / `PUT` | `/api/orders/{id}` | Role & owner JWT | Alias for status transition |
| `DELETE` | `/api/orders/{id}` | `admin` JWT | Delete an order |
| `POST` | `/api/orders/{id}/dispatch` | `restaurant` owner / `admin` | Manually trigger/retry dispatch |
| `GET` | `/api/orders/{id}/dispatch` | Involved actor / `admin` | Inspect order dispatch offer history |
| `GET` | `/api/orders/{id}/track` | Order `customer` JWT | Stream SSE (`status`, `location`, `eta`, 15s heartbeats) |
| `POST` / `PUT` | `/api/restaurants/{id}/location` | `restaurant` owner / `admin` | Save restaurant pickup coordinates |
| `POST` | `/api/riders/{id}/location` | `rider` owner JWT | Update rider GPS in Redis (60s online window) & notify SSE subscribers |
| `GET` | `/api/riders/{id}/offers` | `rider` owner / `admin` | List offers as `{"offers":[{"offer_id":"...","order_id":"...",...}]}` |
| `POST` | `/api/riders/{id}/offers/{offerId}/accept` | `rider` owner JWT | Atomically accept within 30s and within capacity |
| `POST` | `/api/riders/{id}/offers/{offerId}/decline` | `rider` owner JWT | Decline and advance to next rider |
| `POST` | `/api/dispatch/offers/{offerId}/accept` | `rider` JWT | Accept offer (rider derived from JWT) |
| `POST` | `/api/dispatch/offers/{offerId}/decline` | `rider` JWT | Decline offer (rider derived from JWT) |
| `POST` | `/api/payments/webhook` | `X-Signature` HMAC-SHA256 | Verify raw body & 5m window, record `payment_events` & set `paid_at` |
| `POST` | `/api/support/ask` | `customer` owner (rate-limited) | Answer order questions via read-only tools + template fallback |
| `GET` | `/api/admin/orders/delays` | `admin` JWT | List active orders with rule-based delay classifications |

### Order Lifecycle & Cancellation Rules

- Primary progression: `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`.
- `PLACED -> ACCEPTED` is blocked (`409 payment_required`) until `paid_at` is set by a valid payment webhook.
- Cancellation (`CANCELLED`) is allowed:
  - from `PLACED` by the customer owner, restaurant owner, or admin;
  - from `ACCEPTED` by the restaurant owner or admin;
  - from `READY` by admin.
  Cancelling cancels pending/accepted `dispatch_offers` and clears `rider_id`. Once `PICKED_UP` or terminal (`DELIVERED`/`CANCELLED`), cancellation and reopening are rejected.

### Endpoint Request & Response Examples

- **Health & Readiness (`GET /healthz`, `GET /readyz`, public):**
  - `GET /readyz` -> `200 OK` `{"status":"ready"}`
- **Register & Login (`POST /api/auth/register`, `POST /api/auth/login`, public IP-limited):**
  - Request: `{"email":"cust@example.com","password":"Password123!","role":"customer"}` -> `201 Created` `{"id":1,"email":"cust@example.com","role":"customer"}`
  - Login: `{"email":"cust@example.com","password":"Password123!"}` -> `200 OK` `{"token":"<jwt>"}`
- **Create Order (`POST /api/orders`, `customer`/`admin` JWT, `Idempotency-Key` header):**
  - Request: `{"customer":"Alice","restaurant_id":2,"delivery_lat":26.85,"delivery_lng":80.95,"total":250}` -> `201 Created` `{"id":"1","status":"PLACED","total":250,...}`
- **Get Order (`GET /api/orders/{id}`, owner/`admin` JWT):**
  - Response: `200 OK` `{"id":"1","status":"PLACED","total":250,...}`
- **List Orders (`GET /api/orders`, authenticated):**
  - Response: `200 OK` `[{"id":"1","status":"PLACED","total":250,...}]` (scoped to caller; `X-Next-Cursor` header when paginated)
- **Payment Webhook (`POST /api/payments/webhook`, `X-Signature: t=<unix>,v1=<hex-hmac>`):**
  - Request: `{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"1","amount":250}}` -> `200 OK` `{"order":{"id":"1","paid_at":"..."},"replayed":false}`
- **Update Order Status (`POST /api/orders/{id}/status`, `PATCH`/`PUT /api/orders/{id}`, role & owner JWT):**
  - Request: `{"status":"ACCEPTED"}` (then `{"status":"READY"}` by restaurant; `{"status":"PICKED_UP"}` / `{"status":"DELIVERED"}` by assigned rider) -> `200 OK` `{"id":"1","status":"READY",...}`
- **Delete Order (`DELETE /api/orders/{id}`, `admin` JWT):**
  - Response: `204 No Content`
- **Restaurant & Rider Locations (`POST/PUT /api/restaurants/{id}/location`, `POST /api/riders/{id}/location`):**
  - Request: `{"lat":26.8467,"lng":80.9462}` -> `200 OK` `{"status":"ok"}`
- **Rider Offers & Accept/Decline (`GET /api/riders/{id}/offers`, `POST /api/riders/{id}/offers/{offerId}/accept|decline`, `POST /api/dispatch/offers/{offerId}/accept|decline`):**
  - `GET /api/riders/{id}/offers` -> `200 OK` `{"offers":[{"offer_id":"1","order_id":"1",...}]}`
  - `POST .../accept` -> `200 OK` `{"order":{...},"offer":{"status":"ACCEPTED",...}}`
- **Dispatch Trigger & History (`POST /api/orders/{id}/dispatch`, `GET /api/orders/{id}/dispatch`):**
  - `POST` -> `202 Accepted` `{"status":"queued"}` ; `GET` -> `200 OK` `{"offers":[...]}`
- **Live SSE Tracking (`GET /api/orders/{id}/track`, order `customer` JWT):**
  - Stream events: `id: 1\nevent: status\ndata: {"order_id":"1","status":"READY","eta_seconds":300,"eta_type":"delivery",...}\n\n`
- **AI Support & Admin Delays (`POST /api/support/ask` customer JWT, `GET /api/admin/orders/delays` admin JWT):**
  - `POST /api/support/ask` `{"order_id":"1","question":"Where is my order?"}` -> `200 OK` `{"answer":"...","status":"READY"}`
  - `GET /api/admin/orders/delays` -> `200 OK` `{"orders":[{"order_id":"1","status":"READY","delay_reason":"none",...}]}`

## Setup & Running Locally

### Requirements
- Go 1.24+
- PostgreSQL 16+ and Redis 7+ (or Docker Compose)

### Environment Configuration
Copy [`.env.example`](file:///d:/Tomato-Live/.env.example) to `.env` and set required values (never commit `.env`):
- `TOMATO_ENV` (`production` default; `development` allows local Postgres without `sslmode=verify-full`), `TOMATO_ADDR` (`:8080` default)
- `POSTGRES_PASSWORD`, `DATABASE_URL` (`sslmode=verify-full` required when `TOMATO_ENV=production`)
- `REDIS_URL` (e.g. `redis://localhost:6379`)
- `JWT_SECRET` (random secret >= 32 bytes)
- `PAYMENT_WEBHOOK_SECRET` (required for `/api/payments/webhook` signature verification and `cmd/simulator`)
- `GEMINI_API_KEY`, `GEMINI_MODEL` (optional; defaults to `gemini-3.5-flash-lite`; falls back to factual template when unset or on API error)
- `SIMULATOR_BASE_URL` (optional; defaults to `http://localhost:8080` for `cmd/simulator`)
- Optional: `ADMIN_EMAIL` & `ADMIN_PASSWORD` (set together to seed admin on startup), `ENABLE_EVAL=false`, `DISPATCH_RADIUS_KM=5`, `DISPATCH_OFFER_TTL=30s`, `RATE_LIMIT_AUTH_PER_MINUTE=10`, `RATE_LIMIT_SUPPORT_PER_MINUTE=5`.

### Database Migrations & Starting the Server + Background Workers
Startup (`cmd/api/main.go`) runs versioned embedded migrations (`000001` through `000006`) automatically under a PostgreSQL advisory lock, then starts the HTTP server **and** the background workers (`riders.Store.StartCleanup` and `dispatch.Service.Start` async worker pool + 1s expiry/recovery sweeper) in one process:

```sh
# Via Docker Compose (Postgres + Redis + API + workers)
docker compose up --build
curl http://localhost:8080/readyz

# Or directly with Go
go run ./cmd/api
```

### Working Test Logins (Register & Login)
Register a `customer`, `restaurant`, or `rider` account and exchange credentials for a 24h JWT:

```sh
# 1. Register a customer (or role: "restaurant" / "rider")
curl -s -X POST http://localhost:8080/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"Password123!","role":"customer"}'

# 2. Login to get a Bearer JWT
curl -s -X POST http://localhost:8080/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"Password123!"}'
```
For `admin` access, configure `ADMIN_EMAIL` and `ADMIN_PASSWORD` in `.env` (never committed) before starting the API, then call `POST /api/auth/login` with those credentials.

### Evaluator Test Actors (`ENABLE_EVAL=true`)
When `ENABLE_EVAL=true` is configured intentionally for evaluation, generate real persisted riders (with initial Redis GPS pings near `near`), restaurants (with pickup coordinates), and customers along with working JWTs:

```sh
curl -s -X POST http://localhost:8080/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders":10,"restaurants":2,"customers":5,"near":{"lat":26.8467,"lng":80.9462},"rider_capacity":2}'
```
When `ENABLE_EVAL=false` (the default), `POST /api/eval/actors` returns `404`.

## Running Tests

```sh
# Unit & HTTP tests (uses in-memory repo & miniredis)
go test -v -count=1 ./...
go vet ./...
go build ./...

# Race detector (Linux/CI or CGO-enabled toolchain)
go test -race ./...
```

To run the full integration and PostgreSQL/Redis stress suites without skips, point `POSTGRES_TEST_URL` and `REDIS_TEST_URL` to disposable test instances:

```sh
POSTGRES_TEST_URL="postgres://tomato:test-password@localhost:5432/tomato_test?sslmode=disable" \
REDIS_TEST_URL="redis://localhost:6379" \
go test -v -count=1 ./...
```

### G2 Load & Dispatch Simulator (`cmd/simulator`)
With the API server running and `ENABLE_EVAL=true`:

```sh
go run ./cmd/simulator -base-url http://localhost:8080 -riders 100 -orders 200 -duration 90s
```
The base URL can also be configured via `SIMULATOR_BASE_URL` (and webhook secret via `PAYMENT_WEBHOOK_SECRET` or `-webhook-secret`). It creates actors via `/api/eval/actors`, runs moving rider GPS ping & offer-acceptance loops, creates/pays/accepts/readies orders, and verifies zero double assignments and zero capacity violations.

## Assumptions & Documented Trade-offs

### M5 Tracking & Delivery Coordinates (Assumptions)
- **Delivery coordinates (`delivery_lat`, `delivery_lng`)**: Optional paired fields accepted **only on order creation** (`POST /orders`, `POST /api/orders`), validated (`[-90,90]`, `[-180,180]`), immutable on `PATCH`/`PUT`, and hashed in `Idempotency-Key` checks.
  - Before pickup (`PLACED`, `ACCEPTED`, `READY`) without delivery coordinates: `eta` returns **pickup ETA** (`eta_type: "pickup"`) from rider to restaurant at 20 km/h.
  - After pickup (`PICKED_UP`) without delivery coordinates: `eta` is `null` (never invented).
  - With delivery coordinates: `eta` (`eta_type: "delivery"`) uses rider -> restaurant -> customer before pickup, and rider -> customer after pickup.
  - Missing rider, missing rider location, or terminal status: `eta` is `null`.
- **Single-instance SSE hub**: `GET /api/orders/{id}/track` uses an in-process hub with buffered non-blocking channels (`16`) and 15s heartbeats; horizontal scaling across multiple API instances requires replacing the hub with Redis Pub/Sub.
- **Fixed operational assumptions (not env-configured)**:
  - Rider online liveness window: `60s` (`riders.OnlineWindow`, Redis `ZSET` score cutoff; stale entries evicted every `10s`).
  - Tracking ETA speed: `20 km/h` (`tracking.RiderSpeedKmH`, straight-line Haversine distance).

### M7 Support Assistant & Delay Rules (Assumptions)
- **Request body**: `POST /api/support/ask` accepts `{"order_id","question"}` (`question` trimmed, max 500 characters).
- **Gemini grounding**: Tools `get_order_status` and `get_rider_eta` fix `order_id` and `customer_id` on the server. Response `status` always comes from the database. Missing key, timeout, or HTTP error falls back to a factual template.
- **Delay rules & thresholds** (`GET /api/admin/orders/delays`):
  - `payment_pending`: `PLACED`, unpaid, age >= 300s (5m)
  - `restaurant_waiting`: `PLACED`, paid, time since `paid_at` >= 300s (5m)
  - `preparing`: `ACCEPTED`, time since `updated_at` >= 1200s (20m)
  - `no_rider_available`: `READY`, no `rider_id`, time since `updated_at` >= 180s (3m)
  - `rider_en_route`: `READY` or `PICKED_UP` with `rider_id`, time since `updated_at` >= 1200s (20m)
  - `none`: terminal (`DELIVERED`/`CANCELLED`) or within thresholds
  - `unknown`: missing timestamps or unrecognized state

### Rate Limiting (Bonus)
- `POST /api/auth/login` and `POST /api/auth/register`: fixed-window per client IP (`RATE_LIMIT_AUTH_PER_MINUTE`, default `10`).
- `POST /api/support/ask`: fixed-window per authenticated user (`RATE_LIMIT_SUPPORT_PER_MINUTE`, default `5`).
- Exceeding limits returns `429 Too Many Requests`, `Retry-After`, and `{"error":{"code":"rate_limited","message":"..."}}`.
- `/api/eval/actors`, rider pings, order creation, offers/accept, and `/api/payments/webhook` are excluded so load tests are never blocked.

## Production Deployment Notes

- Build container: `docker build -t tomato-live .`
- Set `TOMATO_ENV=production` (default) and provide `DATABASE_URL` with `sslmode=verify-full`, `REDIS_URL`, `JWT_SECRET` (>= 32 bytes), and `PAYMENT_WEBHOOK_SECRET` via secret manager.
- Configure `/healthz` as liveness probe and `/readyz` as readiness probe.
- Run a single API instance while using the in-process SSE hub/rate-limiter, or replace those two in-memory components with Redis Pub/Sub and Redis INCR before horizontally scaling replicas.

## AI Usage Log

- AI coding assistants (Antigravity / Gemini) were used during implementation, auditing, and verification for:
  - Go package scaffolding (`auth`, `orders`, `riders`, `dispatch`, `tracking`, `support`, `httpapi`), PostgreSQL migrations (`000001`–`000006`), and OpenAPI/architecture documentation.
  - Debugging Gemini 3.5 tool-calling round-trips (`thoughtSignature` preservation in `internal/support/gemini.go` and defaulting to `gemini-3.5-flash-lite`).
  - Building the configurable G2 HTTP simulator (`cmd/simulator/main.go`) and increasing `cmd/api/main.go` `WriteTimeout` to 60s so `/api/eval/actors` with 100+ actors does not time out.
- All generated code and safety invariants were verified directly by running `go vet ./...`, `go build ./...`, `go test -count=1 ./...` against live PostgreSQL 16 and Redis 7 containers, a live `GEMINI_API_KEY` tool-calling test (`TestLiveGeminiSupportQuestion`), and a local G2 simulation (100 moving riders, 200 orders, 0 double assignments, 0 capacity violations).
