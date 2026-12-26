# Architecture

Tomato Live is a modular Go HTTP service backed by **PostgreSQL** (system of
record for users, riders, orders, idempotency keys, dispatch offers, and payment
events) and **Redis** (low-latency geospatial index and liveness tracking for
online riders).

## High-Level System Diagram

```text
                        +-----------------------------+
                        |   TLS Ingress / Load Bal.   |
                        +--------------+--------------+
                                       |
                                       v
+-----------------------------------------------------------------------------+
|                            Tomato Live API (cmd/api)                        |
|                                                                             |
|  HTTP Layer (internal/httpapi)                                              |
|    - Auth & RBAC (JWT HS256, customer/restaurant/rider/admin)               |
|    - Order Lifecycle, Payments Webhook, SSE /track, /docs, /api/support/ask |
|    - Fixed-window Rate Limiter (auth IP, support/ask user)                  |
|                                                                             |
|  Domain & Background Workers                                                |
|    - Dispatch Engine (internal/dispatch): bounded async queue + worker pool |
|      + periodic expiry/recovery sweeper                                     |
|    - Tracking Hub (internal/tracking): single-instance in-process SSE hub   |
|    - Rider Cleanup (internal/riders): periodic Redis stale-rider eviction   |
|    - AI Support (internal/support): Gemini tool-calling + delay classifier  |
+----------------------+-------------------------------+----------------------+
                       |                               |
                       v                               v
        +------------------------------+    +-------------------------+
        |         PostgreSQL 16+       |    |        Redis 7+         |
        | - users, riders              |    | - riders:geo (GEO)      |
        | - orders, idempotency_keys   |    | - riders:last_seen (Z)  |
        | - restaurant_locations       |    +-------------------------+
        | - dispatch_offers            |
        | - payment_events             |
        +------------------------------+
```

## Request & Domain Flows

### 1. Request Flow (`internal/httpapi`)
- Every HTTP request passes through `requestLogging` (panic recovery, structured
  `slog` JSON logging, `statusRecorder` implementing `Unwrap()` for
  `http.ResponseController`).
- Protected routes run `RequireAuth` (HS256 JWT validation with explicit
  algorithm whitelist and expiration check) and role/ownership middleware
  (`RequireRole`, `OwnsRider`, `OwnsRestaurant`, `canViewOrder`).
- JSON decoding enforces a 1 MiB body limit (`http.MaxBytesReader`), rejects
  unknown fields (`DisallowUnknownFields`), and rejects trailing JSON values.

### 2. Asynchronous Dispatch Flow (`internal/dispatch`)
- **HTTP boundary**: When `POST /api/orders/{id}/status` (or `PATCH`/`PUT`)
  transitions an order to `READY`, the transaction commits the `READY` state in
  PostgreSQL and pushes the order ID onto a bounded in-memory worker queue via
  non-blocking `dispatcher.Enqueue(order.ID)`. Dispatch **never** runs
  synchronously inside the order HTTP handler.
- **Worker pool & sweeper**: `dispatch.Service.Start` launches background worker
  goroutines consuming `readyQueue`, immediately sweeps PostgreSQL at startup for
  crash recovery, and ticks every `1s` to call `ProcessPending`.
- **Durable safety**: If the in-memory queue is full or the process restarts,
  orders with `status = 'READY' AND rider_id IS NULL` remain in PostgreSQL and
  are picked up automatically by the sweeper.

### 3. Location Ingestion Flow (`internal/riders`)
- Riders call `POST /api/riders/{id}/location` (~every 5s).
- `Store.Ping` executes an atomic Redis `TxPipelined` `GEOADD riders:geo` and
  `ZADD riders:last_seen <unix_ms>`.
- `Nearest` and `Get` exclude any rider whose `last_seen` score is older than
  `60s` (`OnlineWindow`). A background goroutine (`StartCleanup`) evicts stale
  members every `10s`.
- **Redis restart behavior**: If Redis restarts empty or loses volatile state,
  online riders become invisible to dispatch until their next location ping
  (~5s), while existing PostgreSQL assignments and capacities remain intact.

### 4. Rider Assignment & Concurrency Strategy (`internal/storage/postgres`)
- **Database-enforced invariants**:
  1. `dispatch_offers_one_pending_per_order`: `UNIQUE (order_id) WHERE status = 'PENDING'`
  2. `dispatch_offers_one_accepted_per_order`: `UNIQUE (order_id) WHERE status = 'ACCEPTED'`
  3. `dispatch_offers_order_round_rider_unique`: `UNIQUE (order_id, dispatch_round, rider_id)`
  4. `riders.capacity CHECK (capacity > 0)`
- **Strict lock ordering** prevents AB-BA deadlocks across concurrent workers
  and acceptors:
  `orders (FOR UPDATE)` -> `dispatch_offers (FOR UPDATE)` -> single `riders (FOR UPDATE)`.
- **Offer creation (`TryCreateOffer`)**: Locks the `orders` row, expires any
  stale `PENDING` offer (`expires_at <= now`), reads untried riders in nearest
  order, locks one eligible candidate rider, verifies
  `active_orders (READY, PICKED_UP) + active_pending_offers < riders.capacity`,
  and inserts a 30s `PENDING` offer.
- **Offer acceptance (`AcceptOffer`)**: Locks `orders` then `dispatch_offers`,
  verifies ownership, checks `!now.Before(expires_at)` (marking `EXPIRED` and
  re-dispatching if late), locks the `riders` row, re-verifies active order
  count `< capacity`, marks offer `ACCEPTED`, and sets `orders.rider_id` with
  `WHERE status = 'READY' AND rider_id IS NULL`.

### 5. Payment Flow (`POST /api/payments/webhook`)
- Reads raw request bytes before JSON decoding, enforces `X-Signature`
  (`t=<unix>,v1=<lower-hex HMAC-SHA256>`) with constant-time `hmac.Equal`, and
  rejects timestamp skew > 5 minutes.
- In one PostgreSQL transaction: locks the `orders` row `FOR UPDATE`, inserts
  into `payment_events (id PRIMARY KEY) ON CONFLICT (id) DO NOTHING` (returning
  `200` idempotently on duplicates), refuses to reopen `CANCELLED` orders,
  verifies `amount == order.total` (rolling back on `400`/`404`), and sets
  `paid_at = COALESCE(paid_at, now())`.
- Transitioning `PLACED -> ACCEPTED` enforces `paid_at IS NOT NULL` in both
  the HTTP handler and PostgreSQL SQL `UPDATE`.

### 6. Live Tracking Flow (`internal/tracking`, `GET /api/orders/{id}/track`)
- Authorizes only the order's customer (`customer_id == principal.UserID`).
- Clears `http.Server.WriteTimeout` via `http.NewResponseController(w).SetWriteDeadline(time.Time{})`.
- Emits an initial `status` snapshot with current status, Redis rider location,
  and Haversine ETA at 20 km/h (`pickup` or `delivery` depending on order
  status and presence of `delivery_lat`/`delivery_lng`), followed by monotonic
  `id:`-tagged `status` events (post-commit), `location` events (on assigned
  rider pings), and `: heartbeat` comments every 15s.
- Slow clients drop messages on full buffered channels (`16`) so other
  subscribers are never blocked; disconnect unsubscribes via `sync.Once`.

### 7. AI Support Flow (`internal/support`)
- `POST /api/support/ask` verifies customer ownership (`403`/`404`) **before**
  invoking Gemini (`GEMINI_API_KEY` / `GEMINI_MODEL`).
- Exposes only read-only `get_order_status` and `get_rider_eta` tools bound on
  the server to the authenticated `order_id`; model-supplied IDs are ignored,
  and response `status` always comes directly from PostgreSQL.
- Fails closed to a factual template response on provider errors, rate limits,
  or timeouts.
- `GET /api/admin/orders/delays` classifies active orders deterministically using
  code rules (`payment_pending`, `restaurant_waiting`, `preparing`,
  `no_rider_available`, `rider_en_route`, `none`, `unknown`).

## Data Model (Migrations 1–6)

1. `000001_orders.sql`: `orders`, `idempotency_keys`.
2. `000002_auth.sql`: `users`, `riders` (`capacity > 0`).
3. `000003_order_checkout.sql`: `customer_id`, `restaurant_id`, `rider_id`,
   `items`, `total`, `paid_at`, scoped `idempotency_keys (customer_id, key)`.
4. `000004_dispatch.sql`: `pickup_lat`/`pickup_lng`, `dispatch_round`,
   `restaurant_locations`, `dispatch_offers` + partial unique/load indexes.
5. `000005_payment_events.sql`: `payment_events (id TEXT PRIMARY KEY)`.
6. `000006_order_delivery_coords.sql`: nullable paired `delivery_lat`/`delivery_lng`.

## Trade-offs & Scaling Limits

| Component | Current Choice | Trade-off / Scaling Path |
| --- | --- | --- |
| Deployment topology | Single modular Go binary | Zero network hops between API & workers; worker count configurable. |
| SSE Tracking Hub | In-process `sync.RWMutex` map | Scoped to a single API instance; multi-instance requires Redis Pub/Sub. |
| Dispatch Queue | Bounded Go channel + Postgres sweeper | Microsecond local latency + DB durability on restart; multi-worker instances share DB locks safely. |
| Rate Limiter | Fixed-window in-memory map | Zero Redis overhead; per-instance limits (move to Redis INCR/Lua for multi-replica). |

## Deployment Architecture

- Multi-stage distroless non-root container (`Dockerfile`), read-only rootfs in
  `compose.yaml`, `CAP_DROP ALL`, `no-new-privileges`.
- Advisory-locked migrations execute automatically on startup (`Migrate`).
- Production mode (`TOMATO_ENV=production`) requires `sslmode=verify-full` on
  `DATABASE_URL`.
- Graceful shutdown drains in-flight HTTP requests (10s timeout) and cancels
  background dispatch and cleanup workers via `signal.NotifyContext`.
