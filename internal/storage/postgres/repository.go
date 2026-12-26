package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/dispatch"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed migrations/000001_orders.sql
var initialMigration string

//go:embed migrations/000002_auth.sql
var authMigration string

//go:embed migrations/000003_order_checkout.sql
var orderCheckoutMigration string

//go:embed migrations/000004_dispatch.sql
var dispatchMigration string

//go:embed migrations/000005_payment_events.sql
var paymentEventsMigration string

//go:embed migrations/000006_order_delivery_coords.sql
var orderDeliveryCoordsMigration string

const migrationVersion = 6

type Repository struct {
	db *sql.DB
}

var (
	_ auth.UserRepository      = (*Repository)(nil)
	_ orders.Repository        = (*Repository)(nil)
	_ orders.PaymentProcessor  = (*Repository)(nil)
	_ orders.ActiveOrderLister = (*Repository)(nil)
	_ orders.ActiveOrdersQuery = (*Repository)(nil)
	_ orders.ScopedLister      = (*Repository)(nil)
	_ dispatch.Store           = (*Repository)(nil)
)

func Open(ctx context.Context, databaseURL string) (*sql.DB, error) {
	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return nil, fmt.Errorf("open PostgreSQL connection pool: %w", err)
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetConnMaxIdleTime(time.Minute)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	return db, nil
}

func NewRepository(db *sql.DB) *Repository {
	return &Repository{db: db}
}

func (repository *Repository) CreateUser(ctx context.Context, email string, passwordHash string, role auth.Role) (auth.User, error) {
	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return auth.User{}, fmt.Errorf("begin user creation: %w", err)
	}
	defer tx.Rollback()

	var user auth.User
	err = tx.QueryRowContext(ctx,
		`INSERT INTO users (email, password_hash, role)
		 VALUES ($1, $2, $3)
		 RETURNING id, email, password_hash, role`,
		email, passwordHash, role,
	).Scan(&user.ID, &user.Email, &user.PasswordHash, &user.Role)
	if err != nil {
		if isUniqueViolation(err) {
			return auth.User{}, auth.ErrEmailExists
		}
		return auth.User{}, fmt.Errorf("insert user: %w", err)
	}
	if user.Role == auth.RoleRider {
		if _, err := tx.ExecContext(ctx, `INSERT INTO riders (user_id) VALUES ($1)`, user.ID); err != nil {
			return auth.User{}, fmt.Errorf("create rider record: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return auth.User{}, fmt.Errorf("commit user creation: %w", err)
	}
	return user, nil
}

func (repository *Repository) GetUserByEmail(ctx context.Context, email string) (auth.User, error) {
	var user auth.User
	err := repository.db.QueryRowContext(ctx,
		`SELECT id, email, password_hash, role FROM users WHERE lower(email) = lower($1)`,
		email,
	).Scan(&user.ID, &user.Email, &user.PasswordHash, &user.Role)
	if errors.Is(err, sql.ErrNoRows) {
		return auth.User{}, auth.ErrUserNotFound
	}
	if err != nil {
		return auth.User{}, fmt.Errorf("select user by email: %w", err)
	}
	return user, nil
}

func (repository *Repository) CreateRider(ctx context.Context, email string, passwordHash string, capacity int) (auth.User, error) {
	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return auth.User{}, fmt.Errorf("begin rider creation: %w", err)
	}
	defer tx.Rollback()

	var user auth.User
	err = tx.QueryRowContext(ctx,
		`INSERT INTO users (email, password_hash, role)
		 VALUES ($1, $2, $3)
		 RETURNING id, email, password_hash, role`,
		email, passwordHash, auth.RoleRider,
	).Scan(&user.ID, &user.Email, &user.PasswordHash, &user.Role)
	if err != nil {
		if isUniqueViolation(err) {
			return auth.User{}, auth.ErrEmailExists
		}
		return auth.User{}, fmt.Errorf("insert rider user: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO riders (user_id, capacity) VALUES ($1, $2)`,
		user.ID, capacity,
	); err != nil {
		return auth.User{}, fmt.Errorf("create rider record: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return auth.User{}, fmt.Errorf("commit rider creation: %w", err)
	}
	return user, nil
}

func (repository *Repository) SeedAdmin(ctx context.Context, email string, passwordHash string) error {
	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin admin seed: %w", err)
	}
	defer tx.Rollback()

	result, err := tx.ExecContext(ctx,
		`INSERT INTO users (email, password_hash, role)
		 VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		email, passwordHash, auth.RoleAdmin,
	)
	if err != nil {
		return fmt.Errorf("insert configured admin: %w", err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check configured admin insert: %w", err)
	}
	if inserted == 0 {
		var existingRole auth.Role
		if err := tx.QueryRowContext(ctx,
			`SELECT role FROM users WHERE lower(email) = lower($1)`,
			email,
		).Scan(&existingRole); err != nil {
			return fmt.Errorf("read configured admin: %w", err)
		}
		if existingRole != auth.RoleAdmin {
			return auth.ErrAdminConflict
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit admin seed: %w", err)
	}
	return nil
}

func isUniqueViolation(err error) bool {
	type sqlStateError interface {
		SQLState() string
	}
	var stateError sqlStateError
	return errors.As(err, &stateError) && stateError.SQLState() == "23505"
}

func Migrate(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin database migration: %w", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(74123001)`); err != nil {
		return fmt.Errorf("lock database migrations: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version BIGINT PRIMARY KEY,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
	)`); err != nil {
		return fmt.Errorf("create migration history: %w", err)
	}

	var newerVersion bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM schema_migrations WHERE version > $1
	)`, migrationVersion).Scan(&newerVersion); err != nil {
		return fmt.Errorf("check migration compatibility: %w", err)
	}
	if newerVersion {
		return fmt.Errorf("database schema is newer than this application (supported version %d)", migrationVersion)
	}

	for _, migration := range []struct {
		version int
		content string
	}{
		{version: 1, content: initialMigration},
		{version: 2, content: authMigration},
		{version: 3, content: orderCheckoutMigration},
		{version: 4, content: dispatchMigration},
		{version: 5, content: paymentEventsMigration},
		{version: 6, content: orderDeliveryCoordsMigration},
	} {
		var applied bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM schema_migrations WHERE version = $1
		)`, migration.version).Scan(&applied); err != nil {
			return fmt.Errorf("read migration history for version %d: %w", migration.version, err)
		}
		if applied {
			continue
		}
		if _, err := tx.ExecContext(ctx, migration.content); err != nil {
			return fmt.Errorf("apply database migration %d: %w", migration.version, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, migration.version); err != nil {
			return fmt.Errorf("record database migration %d: %w", migration.version, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit database migration: %w", err)
	}
	return nil
}

const orderColumns = `id::text, customer, status, customer_id, restaurant_id, rider_id, pickup_lat, pickup_lng, delivery_lat, delivery_lng, total, paid_at, created_at, updated_at`

func (repository *Repository) Create(ctx context.Context, order orders.Order) (orders.Order, error) {
	if order.Status == "" {
		order.Status = orders.StatusPlaced
	}
	if err := validateNewOrder(order); err != nil {
		return orders.Order{}, err
	}
	return scanOrder(repository.db.QueryRowContext(ctx,
		`INSERT INTO orders (customer, status, customer_id, restaurant_id, pickup_lat, pickup_lng, delivery_lat, delivery_lng, total)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		 RETURNING `+orderColumns,
		orderCustomer(order),
		order.Status,
		nullInt64(order.CustomerID),
		nullInt64(order.RestaurantID),
		nullFloat64(order.PickupLat),
		nullFloat64(order.PickupLng),
		nullFloat64(order.DeliveryLat),
		nullFloat64(order.DeliveryLng),
		order.Total,
	))
}

func (repository *Repository) CreateIdempotent(ctx context.Context, key string, order orders.Order) (orders.Order, bool, error) {
	key = strings.TrimSpace(key)
	if key == "" || len(key) > 200 {
		return orders.Order{}, false, orders.ErrInvalidIdempotencyKey
	}
	if order.Status == "" {
		order.Status = orders.StatusPlaced
	}
	if err := validateNewOrder(order); err != nil {
		return orders.Order{}, false, err
	}
	customer := orderCustomer(order)
	order.Customer = customer
	order.CustomerName = customer

	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return orders.Order{}, false, fmt.Errorf("begin idempotent order creation: %w", err)
	}
	defer tx.Rollback()

	lockKey := key
	if order.CustomerID != nil {
		lockKey = fmt.Sprintf("%d:%s", *order.CustomerID, key)
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, lockKey); err != nil {
		return orders.Order{}, false, fmt.Errorf("lock idempotency key: %w", err)
	}

	reqHash := orderCreateHash(customer, order)

	var priorCustomer string
	var priorStatus orders.Status
	var priorResponse []byte
	var priorHash []byte
	if order.CustomerID == nil {
		err = tx.QueryRowContext(ctx,
			`SELECT request_customer, request_status, response, request_hash
			 FROM idempotency_keys WHERE key = $1 AND customer_id IS NULL`,
			key,
		).Scan(&priorCustomer, &priorStatus, &priorResponse, &priorHash)
	} else {
		err = tx.QueryRowContext(ctx,
			`SELECT request_customer, request_status, response, request_hash
			 FROM idempotency_keys WHERE key = $1 AND customer_id = $2`,
			key, *order.CustomerID,
		).Scan(&priorCustomer, &priorStatus, &priorResponse, &priorHash)
	}
	if err == nil {
		if priorCustomer != customer || priorStatus != order.Status {
			return orders.Order{}, false, orders.ErrIdempotencyConflict
		}
		if len(priorHash) > 0 && !bytes.Equal(priorHash, reqHash) {
			return orders.Order{}, false, orders.ErrIdempotencyConflict
		}
		var priorOrder orders.Order
		if err := json.Unmarshal(priorResponse, &priorOrder); err != nil {
			return orders.Order{}, false, fmt.Errorf("decode idempotent order response: %w", err)
		}
		if !equalInt64Ptr(priorOrder.RestaurantID, order.RestaurantID) ||
			!equalFloat64Ptr(priorOrder.PickupLat, order.PickupLat) ||
			!equalFloat64Ptr(priorOrder.PickupLng, order.PickupLng) ||
			!equalFloat64Ptr(priorOrder.DeliveryLat, order.DeliveryLat) ||
			!equalFloat64Ptr(priorOrder.DeliveryLng, order.DeliveryLng) ||
			priorOrder.Total != order.Total {
			return orders.Order{}, false, orders.ErrIdempotencyConflict
		}
		if err := tx.Commit(); err != nil {
			return orders.Order{}, false, fmt.Errorf("commit idempotent order replay: %w", err)
		}
		return priorOrder, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return orders.Order{}, false, fmt.Errorf("read idempotency key: %w", err)
	}

	created, err := scanOrder(tx.QueryRowContext(ctx,
		`INSERT INTO orders (customer, status, customer_id, restaurant_id, pickup_lat, pickup_lng, delivery_lat, delivery_lng, total)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		 RETURNING `+orderColumns,
		customer,
		order.Status,
		nullInt64(order.CustomerID),
		nullInt64(order.RestaurantID),
		nullFloat64(order.PickupLat),
		nullFloat64(order.PickupLng),
		nullFloat64(order.DeliveryLat),
		nullFloat64(order.DeliveryLng),
		order.Total,
	))
	if err != nil {
		return orders.Order{}, false, err
	}
	created.CustomerName = created.Customer
	response, err := json.Marshal(created)
	if err != nil {
		return orders.Order{}, false, fmt.Errorf("encode idempotent order response: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO idempotency_keys (key, customer_id, request_customer, request_status, request_hash, response)
		 VALUES ($1, $2, $3, $4, $5, $6::jsonb)`,
		key, nullInt64(order.CustomerID), customer, order.Status, reqHash, response,
	); err != nil {
		return orders.Order{}, false, fmt.Errorf("save idempotent order response: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return orders.Order{}, false, fmt.Errorf("commit idempotent order creation: %w", err)
	}
	return created, false, nil
}

func (repository *Repository) Get(ctx context.Context, id string) (orders.Order, error) {
	numericID, err := parseID(id)
	if err != nil {
		return orders.Order{}, orders.ErrNotFound
	}
	order, err := scanOrder(repository.db.QueryRowContext(ctx,
		`SELECT `+orderColumns+` FROM orders WHERE id = $1`, numericID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return orders.Order{}, orders.ErrNotFound
	}
	return order, err
}

func (repository *Repository) List(ctx context.Context, afterID int64, limit int) ([]orders.Order, error) {
	if afterID < 0 || limit < 1 || limit > orders.MaxPageSize {
		return nil, orders.ErrInvalidPagination
	}
	rows, err := repository.db.QueryContext(ctx,
		`SELECT `+orderColumns+` FROM orders
		 WHERE id > $1 ORDER BY id LIMIT $2`,
		afterID, limit+1,
	)
	if err != nil {
		return nil, fmt.Errorf("list orders: %w", err)
	}
	defer rows.Close()

	result := make([]orders.Order, 0)
	for rows.Next() {
		order, err := scanOrder(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, order)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate orders: %w", err)
	}
	return result, nil
}

func (repository *Repository) ListScoped(ctx context.Context, afterID int64, limit int, scope orders.OrderScope) ([]orders.Order, error) {
	if afterID < 0 || limit < 1 || limit > orders.MaxPageSize {
		return nil, orders.ErrInvalidPagination
	}
	rows, err := repository.db.QueryContext(ctx,
		`SELECT `+orderColumns+` FROM orders
		 WHERE id > $1
		   AND ($2::bigint IS NULL OR customer_id = $2)
		   AND ($3::bigint IS NULL OR restaurant_id = $3)
		   AND ($4::bigint IS NULL OR rider_id = $4)
		 ORDER BY id LIMIT $5`,
		afterID,
		nullInt64(scope.CustomerID),
		nullInt64(scope.RestaurantID),
		nullInt64(scope.RiderID),
		limit+1,
	)
	if err != nil {
		return nil, fmt.Errorf("list scoped orders: %w", err)
	}
	defer rows.Close()

	result := make([]orders.Order, 0)
	for rows.Next() {
		order, scanErr := scanOrder(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		result = append(result, order)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate scoped orders: %w", err)
	}
	return result, nil
}

func (repository *Repository) Update(ctx context.Context, order orders.Order, expectedStatus orders.Status) (orders.Order, error) {
	if err := order.Validate(); err != nil {
		return orders.Order{}, err
	}
	if order.Status != expectedStatus {
		if _, err := expectedStatus.Transition(order.Status); err != nil {
			return orders.Order{}, err
		}
	}
	numericID, err := parseID(order.ID)
	if err != nil {
		return orders.Order{}, orders.ErrNotFound
	}

	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return orders.Order{}, fmt.Errorf("begin order update: %w", err)
	}
	defer tx.Rollback()

	updated, err := scanOrder(tx.QueryRowContext(ctx,
		`UPDATE orders
		 SET customer = $1,
		     status = $2,
		     restaurant_id = COALESCE($3, restaurant_id),
		     pickup_lat = COALESCE($4, pickup_lat),
		     pickup_lng = COALESCE($5, pickup_lng),
		     rider_id = CASE WHEN $2 = 'CANCELLED' THEN NULL ELSE rider_id END,
		     updated_at = now()
		 WHERE id = $6
		   AND status = $7
		   AND ($2 <> 'ACCEPTED' OR paid_at IS NOT NULL)
		 RETURNING `+orderColumns,
		orderCustomer(order),
		order.Status,
		nullInt64(order.RestaurantID),
		nullFloat64(order.PickupLat),
		nullFloat64(order.PickupLng),
		numericID,
		expectedStatus,
	))
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return orders.Order{}, fmt.Errorf("update order: %w", err)
		}
		current, getErr := repository.Get(ctx, order.ID)
		if errors.Is(getErr, orders.ErrNotFound) {
			return orders.Order{}, orders.ErrNotFound
		} else if getErr != nil {
			return orders.Order{}, getErr
		}
		if order.Status == orders.StatusAccepted && current.Status == expectedStatus && current.PaidAt == nil {
			return orders.Order{}, orders.ErrPaymentRequired
		}
		return orders.Order{}, orders.ErrOrderConflict
	}

	if updated.Status == orders.StatusCancelled {
		if _, err := tx.ExecContext(ctx,
			`UPDATE dispatch_offers
			 SET status = 'CANCELLED', responded_at = now()
			 WHERE order_id = $1 AND status IN ('PENDING', 'ACCEPTED')`,
			numericID,
		); err != nil {
			return orders.Order{}, fmt.Errorf("cancel dispatch offers on cancelled order: %w", err)
		}
	} else if updated.Status != orders.StatusReady {
		if _, err := tx.ExecContext(ctx,
			`UPDATE dispatch_offers
			 SET status = 'CANCELLED', responded_at = now()
			 WHERE order_id = $1 AND status = 'PENDING'`,
			numericID,
		); err != nil {
			return orders.Order{}, fmt.Errorf("cancel pending dispatch offers: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return orders.Order{}, fmt.Errorf("commit order update: %w", err)
	}
	return updated, nil
}

func (repository *Repository) ProcessPaymentWebhook(ctx context.Context, event orders.PaymentEvent) (orders.PaymentResult, error) {
	event.ID = strings.TrimSpace(event.ID)
	event.EventType = strings.TrimSpace(event.EventType)
	event.OrderID = strings.TrimSpace(event.OrderID)
	if event.ID == "" || event.EventType == "" || event.OrderID == "" || event.Amount < 0 {
		return orders.PaymentResult{}, orders.ErrInvalidPaymentEvent
	}
	numericOrderID, err := parseID(event.OrderID)
	if err != nil {
		return orders.PaymentResult{}, orders.ErrNotFound
	}

	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return orders.PaymentResult{}, fmt.Errorf("begin payment webhook transaction: %w", err)
	}
	defer tx.Rollback()

	order, err := scanOrder(tx.QueryRowContext(ctx,
		`SELECT `+orderColumns+` FROM orders WHERE id = $1 FOR UPDATE`,
		numericOrderID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return orders.PaymentResult{}, orders.ErrNotFound
	}
	if err != nil {
		return orders.PaymentResult{}, fmt.Errorf("lock order for payment webhook: %w", err)
	}

	insertResult, err := tx.ExecContext(ctx,
		`INSERT INTO payment_events (id, event_type, order_id, amount)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (id) DO NOTHING`,
		event.ID, event.EventType, numericOrderID, event.Amount,
	)
	if err != nil {
		return orders.PaymentResult{}, fmt.Errorf("record payment event: %w", err)
	}
	inserted, err := insertResult.RowsAffected()
	if err != nil {
		return orders.PaymentResult{}, fmt.Errorf("check payment event insert: %w", err)
	}
	if inserted == 0 {
		if err := tx.Commit(); err != nil {
			return orders.PaymentResult{}, fmt.Errorf("commit replayed payment event: %w", err)
		}
		return orders.PaymentResult{Order: order, Replayed: true}, nil
	}

	if order.Status == orders.StatusCancelled {
		if err := tx.Commit(); err != nil {
			return orders.PaymentResult{}, fmt.Errorf("commit cancelled order payment event: %w", err)
		}
		return orders.PaymentResult{Order: order, Replayed: false}, nil
	}

	if event.Amount != order.Total {
		return orders.PaymentResult{}, orders.ErrPaymentAmountMismatch
	}

	if order.PaidAt == nil {
		order, err = scanOrder(tx.QueryRowContext(ctx,
			`UPDATE orders
			 SET paid_at = COALESCE(paid_at, now()), updated_at = now()
			 WHERE id = $1
			 RETURNING `+orderColumns,
			numericOrderID,
		))
		if err != nil {
			return orders.PaymentResult{}, fmt.Errorf("mark order paid: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return orders.PaymentResult{}, fmt.Errorf("commit payment webhook: %w", err)
	}
	return orders.PaymentResult{Order: order, Replayed: false}, nil
}

func (repository *Repository) Delete(ctx context.Context, id string) error {
	numericID, err := parseID(id)
	if err != nil {
		return orders.ErrNotFound
	}
	result, err := repository.db.ExecContext(ctx, `DELETE FROM orders WHERE id = $1`, numericID)
	if err != nil {
		return fmt.Errorf("delete order: %w", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check deleted order: %w", err)
	}
	if deleted == 0 {
		return orders.ErrNotFound
	}
	return nil
}

func (repository *Repository) ActiveOrdersByRider(ctx context.Context, riderID int64) ([]orders.Order, error) {
	rows, err := repository.db.QueryContext(ctx,
		`SELECT `+orderColumns+` FROM orders
		 WHERE rider_id = $1 AND status IN ('READY', 'PICKED_UP')
		 ORDER BY id`,
		riderID,
	)
	if err != nil {
		return nil, fmt.Errorf("list active orders for rider: %w", err)
	}
	defer rows.Close()

	result := make([]orders.Order, 0)
	for rows.Next() {
		order, scanErr := scanOrder(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		result = append(result, order)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active orders for rider: %w", err)
	}
	return result, nil
}

func (repository *Repository) ListActiveOrders(ctx context.Context, limit int) ([]orders.Order, error) {
	if limit <= 0 {
		limit = orders.MaxPageSize
	}
	rows, err := repository.db.QueryContext(ctx,
		`SELECT `+orderColumns+` FROM orders
		 WHERE status NOT IN ('DELIVERED', 'CANCELLED')
		 ORDER BY created_at ASC, id ASC
		 LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list active orders: %w", err)
	}
	defer rows.Close()

	result := make([]orders.Order, 0)
	for rows.Next() {
		order, scanErr := scanOrder(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		result = append(result, order)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active orders: %w", err)
	}
	return result, nil
}

func (repository *Repository) SetRestaurantLocation(ctx context.Context, restaurantID int64, point riders.Point) error {
	if err := dispatch.ValidatePoint(point); err != nil {
		return err
	}
	_, err := repository.db.ExecContext(ctx,
		`INSERT INTO restaurant_locations (restaurant_id, lat, lng, updated_at)
		 VALUES ($1, $2, $3, now())
		 ON CONFLICT (restaurant_id) DO UPDATE
		     SET lat = EXCLUDED.lat, lng = EXCLUDED.lng, updated_at = now()`,
		restaurantID, point.Lat, point.Lng,
	)
	if err != nil {
		return fmt.Errorf("set restaurant location: %w", err)
	}
	return nil
}

func (repository *Repository) GetRestaurantLocation(ctx context.Context, restaurantID int64) (riders.Point, bool, error) {
	var point riders.Point
	err := repository.db.QueryRowContext(ctx,
		`SELECT lat, lng FROM restaurant_locations WHERE restaurant_id = $1`,
		restaurantID,
	).Scan(&point.Lat, &point.Lng)
	if errors.Is(err, sql.ErrNoRows) {
		return riders.Point{}, false, nil
	}
	if err != nil {
		return riders.Point{}, false, fmt.Errorf("get restaurant location: %w", err)
	}
	return point, true, nil
}

func (repository *Repository) GetPickupTarget(ctx context.Context, orderID string) (dispatch.PickupTarget, error) {
	numericID, err := parseID(orderID)
	if err != nil {
		return dispatch.PickupTarget{}, orders.ErrNotFound
	}
	var target dispatch.PickupTarget
	var riderID sql.NullInt64
	var restaurantID sql.NullInt64
	var lat sql.NullFloat64
	var lng sql.NullFloat64
	err = repository.db.QueryRowContext(ctx,
		`SELECT o.id::text, o.status, o.rider_id, o.restaurant_id,
		        COALESCE(o.pickup_lat, rl.lat),
		        COALESCE(o.pickup_lng, rl.lng)
		 FROM orders o
		 LEFT JOIN restaurant_locations rl ON rl.restaurant_id = o.restaurant_id
		 WHERE o.id = $1`,
		numericID,
	).Scan(&target.OrderID, &target.Status, &riderID, &restaurantID, &lat, &lng)
	if errors.Is(err, sql.ErrNoRows) {
		return dispatch.PickupTarget{}, orders.ErrNotFound
	}
	if err != nil {
		return dispatch.PickupTarget{}, fmt.Errorf("get order pickup target: %w", err)
	}
	if riderID.Valid {
		v := riderID.Int64
		target.RiderID = &v
	}
	if restaurantID.Valid {
		v := restaurantID.Int64
		target.RestaurantID = &v
	}
	if lat.Valid && lng.Valid {
		target.Point = riders.Point{Lat: lat.Float64, Lng: lng.Float64}
		target.HasPoint = true
	}
	return target, nil
}

func (repository *Repository) ResetDispatchRound(ctx context.Context, orderID string) error {
	numericID, err := parseID(orderID)
	if err != nil {
		return orders.ErrNotFound
	}
	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin dispatch round reset: %w", err)
	}
	defer tx.Rollback()

	var status orders.Status
	var riderID sql.NullInt64
	err = tx.QueryRowContext(ctx,
		`SELECT status, rider_id FROM orders WHERE id = $1 FOR UPDATE`,
		numericID,
	).Scan(&status, &riderID)
	if errors.Is(err, sql.ErrNoRows) {
		return orders.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("lock order for dispatch round reset: %w", err)
	}
	if riderID.Valid {
		return dispatch.ErrOrderAlreadyAssigned
	}
	if status != orders.StatusReady {
		return dispatch.ErrOrderNotReady
	}

	var hasPending bool
	if err := tx.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING')`,
		numericID,
	).Scan(&hasPending); err != nil {
		return fmt.Errorf("check pending offer before round reset: %w", err)
	}
	if hasPending {
		return tx.Commit()
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE orders SET dispatch_round = dispatch_round + 1, updated_at = now() WHERE id = $1`,
		numericID,
	); err != nil {
		return fmt.Errorf("increment dispatch round: %w", err)
	}
	return tx.Commit()
}

func (repository *Repository) TryCreateOffer(
	ctx context.Context,
	orderID string,
	now time.Time,
	ttl time.Duration,
	candidates []riders.NearbyRider,
) (dispatch.Offer, error) {
	numericID, err := parseID(orderID)
	if err != nil {
		return dispatch.Offer{}, orders.ErrNotFound
	}

	maxAttempts := len(candidates) + 1
	for attempt := 0; attempt < maxAttempts; attempt++ {
		offer, retry, tryErr := repository.tryCreateOfferOnce(ctx, numericID, now, ttl, candidates)
		if retry {
			continue
		}
		return offer, tryErr
	}
	return dispatch.Offer{}, dispatch.ErrNoAvailableRiders
}

func (repository *Repository) tryCreateOfferOnce(
	ctx context.Context,
	numericID int64,
	now time.Time,
	ttl time.Duration,
	candidates []riders.NearbyRider,
) (dispatch.Offer, bool, error) {
	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return dispatch.Offer{}, false, fmt.Errorf("begin create dispatch offer: %w", err)
	}
	defer tx.Rollback()

	txNow, err := resolveTxNow(ctx, tx, now)
	if err != nil {
		return dispatch.Offer{}, false, err
	}

	var status orders.Status
	var riderID sql.NullInt64
	var dispatchRound int
	err = tx.QueryRowContext(ctx,
		`SELECT status, rider_id, dispatch_round FROM orders WHERE id = $1 FOR UPDATE`,
		numericID,
	).Scan(&status, &riderID, &dispatchRound)
	if errors.Is(err, sql.ErrNoRows) {
		return dispatch.Offer{}, false, orders.ErrNotFound
	}
	if err != nil {
		return dispatch.Offer{}, false, fmt.Errorf("lock order for dispatch: %w", err)
	}
	if riderID.Valid {
		return dispatch.Offer{}, false, dispatch.ErrOrderAlreadyAssigned
	}
	if status != orders.StatusReady {
		return dispatch.Offer{}, false, dispatch.ErrOrderNotReady
	}

	expiredStale := false
	existing, err := scanOffer(tx.QueryRowContext(ctx,
		`SELECT id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at
		 FROM dispatch_offers
		 WHERE order_id = $1 AND status = 'PENDING'
		 FOR UPDATE`,
		numericID,
	))
	if err == nil {
		if txNow.Before(existing.ExpiresAt) {
			if err := tx.Commit(); err != nil {
				return dispatch.Offer{}, false, fmt.Errorf("commit active dispatch offer check: %w", err)
			}
			return existing, false, nil
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = $2 WHERE id = $1`,
			existing.ID, txNow,
		); err != nil {
			return dispatch.Offer{}, false, fmt.Errorf("expire stale dispatch offer: %w", err)
		}
		expiredStale = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return dispatch.Offer{}, false, fmt.Errorf("check existing pending offer: %w", err)
	}

	triedRows, err := tx.QueryContext(ctx,
		`SELECT rider_id FROM dispatch_offers WHERE order_id = $1 AND dispatch_round = $2`,
		numericID, dispatchRound,
	)
	if err != nil {
		return dispatch.Offer{}, false, fmt.Errorf("list tried riders: %w", err)
	}
	tried := make(map[int64]struct{})
	for triedRows.Next() {
		var triedRiderID int64
		if scanErr := triedRows.Scan(&triedRiderID); scanErr != nil {
			_ = triedRows.Close()
			return dispatch.Offer{}, false, fmt.Errorf("scan tried rider: %w", scanErr)
		}
		tried[triedRiderID] = struct{}{}
	}
	if err := triedRows.Err(); err != nil {
		_ = triedRows.Close()
		return dispatch.Offer{}, false, fmt.Errorf("iterate tried riders: %w", err)
	}
	_ = triedRows.Close()

	// Build the ordered list of untried candidate rider IDs and distances.
	untriedIDs := make([]int64, 0, len(candidates))
	untriedDist := make(map[int64]float64, len(candidates))
	for _, candidate := range candidates {
		if _, alreadyTried := tried[candidate.ID]; alreadyTried {
			continue
		}
		if _, dup := untriedDist[candidate.ID]; dup {
			continue
		}
		untriedIDs = append(untriedIDs, candidate.ID)
		untriedDist[candidate.ID] = candidate.Distance
	}
	if len(untriedIDs) == 0 {
		if err := tx.Commit(); err != nil {
			return dispatch.Offer{}, false, fmt.Errorf("commit dispatch round state: %w", err)
		}
		return dispatch.Offer{}, false, dispatch.ErrNoAvailableRiders
	}

	// Select the nearest eligible candidate with apparent capacity in a single
	// batched query (eliminating N+1 round trips while holding orders FOR UPDATE).
	var candidateID int64
	var capacity int
	err = tx.QueryRowContext(ctx,
		`WITH ordered AS (
		     SELECT u.rider_id, u.ord
		     FROM unnest($1::bigint[]) WITH ORDINALITY AS u(rider_id, ord)
		 ),
		 active_orders AS (
		     SELECT rider_id, COUNT(*)::int AS cnt
		     FROM orders
		     WHERE status IN ('READY', 'PICKED_UP') AND rider_id = ANY($1::bigint[])
		     GROUP BY rider_id
		 ),
		 pending_offers AS (
		     SELECT rider_id, COUNT(*)::int AS cnt
		     FROM dispatch_offers
		     WHERE status = 'PENDING' AND expires_at > $2 AND rider_id = ANY($1::bigint[])
		     GROUP BY rider_id
		 )
		 SELECT r.user_id, r.capacity
		 FROM ordered o
		 JOIN riders r ON r.user_id = o.rider_id
		 LEFT JOIN active_orders ao ON ao.rider_id = r.user_id
		 LEFT JOIN pending_offers po ON po.rider_id = r.user_id
		 WHERE COALESCE(ao.cnt, 0) + COALESCE(po.cnt, 0) < r.capacity
		 ORDER BY o.ord ASC
		 LIMIT 1`,
		untriedIDs, txNow,
	).Scan(&candidateID, &capacity)
	if errors.Is(err, sql.ErrNoRows) {
		if err := tx.Commit(); err != nil {
			return dispatch.Offer{}, false, fmt.Errorf("commit dispatch round state: %w", err)
		}
		return dispatch.Offer{}, false, dispatch.ErrNoAvailableRiders
	}
	if err != nil {
		return dispatch.Offer{}, false, fmt.Errorf("select nearest available rider: %w", err)
	}

	// Lock this single candidate rider row and re-verify load to prevent
	// exceeding capacity under parallel dispatch while remaining deadlock-free.
	if err := tx.QueryRowContext(ctx,
		`SELECT capacity FROM riders WHERE user_id = $1 FOR UPDATE`,
		candidateID,
	).Scan(&capacity); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			if expiredStale {
				if err := tx.Commit(); err != nil {
					return dispatch.Offer{}, false, fmt.Errorf("commit stale offer expiry before retry: %w", err)
				}
			}
			return dispatch.Offer{}, true, nil
		}
		return dispatch.Offer{}, false, fmt.Errorf("lock candidate rider %d: %w", candidateID, err)
	}
	currentLoad, err := readRiderLoad(ctx, tx, candidateID, txNow)
	if err != nil {
		return dispatch.Offer{}, false, err
	}
	if currentLoad >= capacity {
		if expiredStale {
			if err := tx.Commit(); err != nil {
				return dispatch.Offer{}, false, fmt.Errorf("commit stale offer expiry before retry: %w", err)
			}
		}
		return dispatch.Offer{}, true, nil
	}

	created, err := scanOffer(tx.QueryRowContext(ctx,
		`INSERT INTO dispatch_offers (order_id, dispatch_round, rider_id, status, distance_km, offered_at, expires_at)
		 VALUES ($1, $2, $3, 'PENDING', $4, $5, $6)
		 RETURNING id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at`,
		numericID, dispatchRound, candidateID, untriedDist[candidateID], txNow, txNow.Add(ttl),
	))
	if err != nil {
		return dispatch.Offer{}, false, fmt.Errorf("insert dispatch offer: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return dispatch.Offer{}, false, fmt.Errorf("commit dispatch offer: %w", err)
	}
	return created, false, nil
}

func readRiderLoad(ctx context.Context, tx *sql.Tx, riderID int64, txNow time.Time) (int, error) {
	var currentLoad int
	if err := tx.QueryRowContext(ctx,
		`SELECT
		     (SELECT COUNT(*) FROM orders WHERE rider_id = $1 AND status IN ('READY', 'PICKED_UP')) +
		     (SELECT COUNT(*) FROM dispatch_offers WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > $2)`,
		riderID, txNow,
	).Scan(&currentLoad); err != nil {
		return 0, fmt.Errorf("check rider %d load: %w", riderID, err)
	}
	return currentLoad, nil
}

func (repository *Repository) AcceptOffer(ctx context.Context, offerID int64, riderID int64, now time.Time) (dispatch.AcceptResult, error) {
	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return dispatch.AcceptResult{}, fmt.Errorf("begin accept offer: %w", err)
	}
	defer tx.Rollback()

	txNow, err := resolveTxNow(ctx, tx, now)
	if err != nil {
		return dispatch.AcceptResult{}, err
	}

	var orderNumericID int64
	err = tx.QueryRowContext(ctx, `SELECT order_id FROM dispatch_offers WHERE id = $1`, offerID).Scan(&orderNumericID)
	if errors.Is(err, sql.ErrNoRows) {
		return dispatch.AcceptResult{}, dispatch.ErrOfferNotFound
	}
	if err != nil {
		return dispatch.AcceptResult{}, fmt.Errorf("lookup offer order: %w", err)
	}

	// Lock in strict global order: orders -> dispatch_offers -> riders.
	order, err := scanOrder(tx.QueryRowContext(ctx,
		`SELECT `+orderColumns+` FROM orders WHERE id = $1 FOR UPDATE`,
		orderNumericID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return dispatch.AcceptResult{}, orders.ErrNotFound
	}
	if err != nil {
		return dispatch.AcceptResult{}, fmt.Errorf("lock order for accept: %w", err)
	}

	offer, err := scanOffer(tx.QueryRowContext(ctx,
		`SELECT id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at
		 FROM dispatch_offers WHERE id = $1 FOR UPDATE`,
		offerID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return dispatch.AcceptResult{}, dispatch.ErrOfferNotFound
	}
	if err != nil {
		return dispatch.AcceptResult{}, fmt.Errorf("lock offer for accept: %w", err)
	}

	if offer.RiderID != riderID {
		return dispatch.AcceptResult{}, dispatch.ErrForbiddenOffer
	}
	if offer.Status != dispatch.OfferPending {
		if offer.Status == dispatch.OfferExpired {
			return dispatch.AcceptResult{Offer: offer}, dispatch.ErrOfferExpired
		}
		return dispatch.AcceptResult{}, dispatch.ErrOfferNotPending
	}
	if !txNow.Before(offer.ExpiresAt) {
		expiredOffer, expErr := scanOffer(tx.QueryRowContext(ctx,
			`UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = $2
			 WHERE id = $1
			 RETURNING id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at`,
			offerID, txNow,
		))
		if expErr != nil {
			return dispatch.AcceptResult{}, fmt.Errorf("mark expired offer on accept: %w", expErr)
		}
		if err := tx.Commit(); err != nil {
			return dispatch.AcceptResult{}, fmt.Errorf("commit expired offer on accept: %w", err)
		}
		return dispatch.AcceptResult{Offer: expiredOffer}, dispatch.ErrOfferExpired
	}

	if order.RiderID != nil {
		return dispatch.AcceptResult{}, dispatch.ErrOrderAlreadyAssigned
	}
	if order.Status != orders.StatusReady {
		return dispatch.AcceptResult{}, dispatch.ErrOrderNotReady
	}

	var capacity int
	err = tx.QueryRowContext(ctx,
		`SELECT capacity FROM riders WHERE user_id = $1 FOR UPDATE`,
		riderID,
	).Scan(&capacity)
	if errors.Is(err, sql.ErrNoRows) {
		return dispatch.AcceptResult{}, dispatch.ErrRiderCapacityExceeded
	}
	if err != nil {
		return dispatch.AcceptResult{}, fmt.Errorf("lock rider for accept: %w", err)
	}

	var activeOrders int
	if err := tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM orders WHERE rider_id = $1 AND status IN ('READY', 'PICKED_UP')`,
		riderID,
	).Scan(&activeOrders); err != nil {
		return dispatch.AcceptResult{}, fmt.Errorf("count active orders for rider: %w", err)
	}
	if activeOrders >= capacity {
		return dispatch.AcceptResult{}, dispatch.ErrRiderCapacityExceeded
	}

	acceptedOffer, err := scanOffer(tx.QueryRowContext(ctx,
		`UPDATE dispatch_offers SET status = 'ACCEPTED', responded_at = $2
		 WHERE id = $1
		 RETURNING id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at`,
		offerID, txNow,
	))
	if err != nil {
		return dispatch.AcceptResult{}, fmt.Errorf("update accepted offer: %w", err)
	}

	assignedOrder, err := scanOrder(tx.QueryRowContext(ctx,
		`UPDATE orders SET rider_id = $1, updated_at = $2
		 WHERE id = $3 AND status = 'READY' AND rider_id IS NULL
		 RETURNING `+orderColumns,
		riderID, txNow, orderNumericID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return dispatch.AcceptResult{}, dispatch.ErrOrderAlreadyAssigned
	}
	if err != nil {
		return dispatch.AcceptResult{}, fmt.Errorf("assign rider to order: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return dispatch.AcceptResult{}, fmt.Errorf("commit offer acceptance: %w", err)
	}
	return dispatch.AcceptResult{
		Order: assignedOrder,
		Offer: acceptedOffer,
	}, nil
}

func (repository *Repository) DeclineOffer(ctx context.Context, offerID int64, riderID int64, now time.Time) (dispatch.Offer, error) {
	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return dispatch.Offer{}, fmt.Errorf("begin decline offer: %w", err)
	}
	defer tx.Rollback()

	txNow, err := resolveTxNow(ctx, tx, now)
	if err != nil {
		return dispatch.Offer{}, err
	}

	var orderNumericID int64
	err = tx.QueryRowContext(ctx, `SELECT order_id FROM dispatch_offers WHERE id = $1`, offerID).Scan(&orderNumericID)
	if errors.Is(err, sql.ErrNoRows) {
		return dispatch.Offer{}, dispatch.ErrOfferNotFound
	}
	if err != nil {
		return dispatch.Offer{}, fmt.Errorf("lookup offer order for decline: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `SELECT 1 FROM orders WHERE id = $1 FOR UPDATE`, orderNumericID); err != nil {
		return dispatch.Offer{}, fmt.Errorf("lock order for decline: %w", err)
	}

	offer, err := scanOffer(tx.QueryRowContext(ctx,
		`SELECT id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at
		 FROM dispatch_offers WHERE id = $1 FOR UPDATE`,
		offerID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return dispatch.Offer{}, dispatch.ErrOfferNotFound
	}
	if err != nil {
		return dispatch.Offer{}, fmt.Errorf("lock offer for decline: %w", err)
	}
	if offer.RiderID != riderID {
		return dispatch.Offer{}, dispatch.ErrForbiddenOffer
	}
	if offer.Status != dispatch.OfferPending {
		if offer.Status == dispatch.OfferExpired {
			return offer, dispatch.ErrOfferExpired
		}
		return dispatch.Offer{}, dispatch.ErrOfferNotPending
	}

	nextStatus := dispatch.OfferDeclined
	var retErr error
	if !txNow.Before(offer.ExpiresAt) {
		nextStatus = dispatch.OfferExpired
		retErr = dispatch.ErrOfferExpired
	}

	updated, err := scanOffer(tx.QueryRowContext(ctx,
		`UPDATE dispatch_offers SET status = $2, responded_at = $3
		 WHERE id = $1
		 RETURNING id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at`,
		offerID, nextStatus, txNow,
	))
	if err != nil {
		return dispatch.Offer{}, fmt.Errorf("update declined offer: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return dispatch.Offer{}, fmt.Errorf("commit offer decline: %w", err)
	}
	return updated, retErr
}

func (repository *Repository) ExpireAndListReadyOrderIDs(ctx context.Context, now time.Time, limit int) ([]string, error) {
	if limit <= 0 {
		limit = 100
	}
	tx, err := repository.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin expire and list ready orders: %w", err)
	}
	defer tx.Rollback()

	txNow, err := resolveTxNow(ctx, tx, now)
	if err != nil {
		return nil, err
	}

	seen := make(map[string]struct{})
	orderIDs := make([]string, 0)

	expiredRows, err := tx.QueryContext(ctx,
		`WITH expired AS (
		     SELECT id
		     FROM dispatch_offers
		     WHERE status = 'PENDING' AND expires_at <= $1
		     ORDER BY expires_at
		     LIMIT $2
		     FOR UPDATE SKIP LOCKED
		 )
		 UPDATE dispatch_offers d
		 SET status = 'EXPIRED', responded_at = $1
		 FROM expired
		 WHERE d.id = expired.id
		 RETURNING d.order_id::text`,
		txNow, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("expire pending dispatch offers: %w", err)
	}
	for expiredRows.Next() {
		var orderID string
		if scanErr := expiredRows.Scan(&orderID); scanErr != nil {
			_ = expiredRows.Close()
			return nil, fmt.Errorf("scan expired offer order id: %w", scanErr)
		}
		if _, exists := seen[orderID]; !exists {
			seen[orderID] = struct{}{}
			orderIDs = append(orderIDs, orderID)
		}
	}
	if err := expiredRows.Err(); err != nil {
		_ = expiredRows.Close()
		return nil, fmt.Errorf("iterate expired offer order ids: %w", err)
	}
	_ = expiredRows.Close()

	if len(orderIDs) < limit {
		remaining := limit - len(orderIDs)
		readyRows, err := tx.QueryContext(ctx,
			`SELECT o.id::text
			 FROM orders o
			 WHERE o.status = 'READY'
			   AND o.rider_id IS NULL
			   AND (
			       (o.pickup_lat IS NOT NULL AND o.pickup_lng IS NOT NULL)
			       OR EXISTS (SELECT 1 FROM restaurant_locations rl WHERE rl.restaurant_id = o.restaurant_id)
			   )
			   AND NOT EXISTS (
			       SELECT 1 FROM dispatch_offers d WHERE d.order_id = o.id AND d.status = 'PENDING'
			   )
			 ORDER BY o.id
			 LIMIT $1`,
			remaining,
		)
		if err != nil {
			return nil, fmt.Errorf("list ready unassigned orders: %w", err)
		}
		for readyRows.Next() {
			var orderID string
			if scanErr := readyRows.Scan(&orderID); scanErr != nil {
				_ = readyRows.Close()
				return nil, fmt.Errorf("scan ready order id: %w", scanErr)
			}
			if _, exists := seen[orderID]; !exists {
				seen[orderID] = struct{}{}
				orderIDs = append(orderIDs, orderID)
			}
		}
		if err := readyRows.Err(); err != nil {
			_ = readyRows.Close()
			return nil, fmt.Errorf("iterate ready order ids: %w", err)
		}
		_ = readyRows.Close()
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit expire and list ready orders: %w", err)
	}
	return orderIDs, nil
}

func (repository *Repository) ListRiderOffers(ctx context.Context, riderID int64, status *dispatch.OfferStatus, now time.Time) ([]dispatch.Offer, error) {
	var nowParam sql.NullTime
	if !now.IsZero() {
		nowParam = sql.NullTime{Time: now.UTC(), Valid: true}
	}

	var rows *sql.Rows
	var err error
	if status == nil {
		rows, err = repository.db.QueryContext(ctx,
			`SELECT id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at
			 FROM dispatch_offers
			 WHERE rider_id = $1
			 ORDER BY id DESC`,
			riderID,
		)
	} else if *status == dispatch.OfferPending {
		rows, err = repository.db.QueryContext(ctx,
			`SELECT id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at
			 FROM dispatch_offers
			 WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > COALESCE($2::timestamptz, now())
			 ORDER BY id DESC`,
			riderID, nowParam,
		)
	} else {
		rows, err = repository.db.QueryContext(ctx,
			`SELECT id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at
			 FROM dispatch_offers
			 WHERE rider_id = $1 AND status = $2
			 ORDER BY id DESC`,
			riderID, string(*status),
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list rider offers: %w", err)
	}
	defer rows.Close()

	offers := make([]dispatch.Offer, 0)
	for rows.Next() {
		offer, scanErr := scanOffer(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan rider offer: %w", scanErr)
		}
		offers = append(offers, offer)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate rider offers: %w", err)
	}
	return offers, nil
}

func (repository *Repository) GetOrderDispatch(ctx context.Context, orderID string) (dispatch.OrderDispatchState, error) {
	order, err := repository.Get(ctx, orderID)
	if err != nil {
		return dispatch.OrderDispatchState{}, err
	}
	numericID, err := parseID(orderID)
	if err != nil {
		return dispatch.OrderDispatchState{}, orders.ErrNotFound
	}
	rows, err := repository.db.QueryContext(ctx,
		`SELECT id, order_id::text, dispatch_round, rider_id, status, distance_km, offered_at, expires_at, responded_at
		 FROM dispatch_offers
		 WHERE order_id = $1
		 ORDER BY id ASC`,
		numericID,
	)
	if err != nil {
		return dispatch.OrderDispatchState{}, fmt.Errorf("list order dispatch offers: %w", err)
	}
	defer rows.Close()

	offers := make([]dispatch.Offer, 0)
	for rows.Next() {
		offer, scanErr := scanOffer(rows)
		if scanErr != nil {
			return dispatch.OrderDispatchState{}, fmt.Errorf("scan order dispatch offer: %w", scanErr)
		}
		offers = append(offers, offer)
	}
	if err := rows.Err(); err != nil {
		return dispatch.OrderDispatchState{}, fmt.Errorf("iterate order dispatch offers: %w", err)
	}
	return dispatch.OrderDispatchState{
		Order:  order,
		Offers: offers,
	}, nil
}

func resolveTxNow(ctx context.Context, tx *sql.Tx, now time.Time) (time.Time, error) {
	if !now.IsZero() {
		return now.UTC(), nil
	}
	var dbNow time.Time
	if err := tx.QueryRowContext(ctx, `SELECT now()`).Scan(&dbNow); err != nil {
		return time.Time{}, fmt.Errorf("read database clock: %w", err)
	}
	return dbNow.UTC(), nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanOrder(row rowScanner) (orders.Order, error) {
	var order orders.Order
	var customerID sql.NullInt64
	var restaurantID sql.NullInt64
	var riderID sql.NullInt64
	var pickupLat sql.NullFloat64
	var pickupLng sql.NullFloat64
	var deliveryLat sql.NullFloat64
	var deliveryLng sql.NullFloat64
	var paidAt sql.NullTime
	if err := row.Scan(
		&order.ID,
		&order.Customer,
		&order.Status,
		&customerID,
		&restaurantID,
		&riderID,
		&pickupLat,
		&pickupLng,
		&deliveryLat,
		&deliveryLng,
		&order.Total,
		&paidAt,
		&order.CreatedAt,
		&order.UpdatedAt,
	); err != nil {
		return orders.Order{}, fmt.Errorf("scan order: %w", err)
	}
	order.CreatedAt = order.CreatedAt.UTC()
	order.UpdatedAt = order.UpdatedAt.UTC()
	order.CustomerName = order.Customer
	if customerID.Valid {
		v := customerID.Int64
		order.CustomerID = &v
	}
	if restaurantID.Valid {
		v := restaurantID.Int64
		order.RestaurantID = &v
	}
	if riderID.Valid {
		v := riderID.Int64
		order.RiderID = &v
	}
	if pickupLat.Valid {
		v := pickupLat.Float64
		order.PickupLat = &v
	}
	if pickupLng.Valid {
		v := pickupLng.Float64
		order.PickupLng = &v
	}
	if deliveryLat.Valid {
		v := deliveryLat.Float64
		order.DeliveryLat = &v
	}
	if deliveryLng.Valid {
		v := deliveryLng.Float64
		order.DeliveryLng = &v
	}
	if paidAt.Valid {
		v := paidAt.Time.UTC()
		order.PaidAt = &v
	}
	return order, nil
}

func orderCreateHash(customer string, order orders.Order) []byte {
	payload, _ := json.Marshal(struct {
		Customer     string        `json:"customer"`
		Status       orders.Status `json:"status"`
		CustomerID   *int64        `json:"customer_id,omitempty"`
		RestaurantID *int64        `json:"restaurant_id,omitempty"`
		PickupLat    *float64      `json:"pickup_lat,omitempty"`
		PickupLng    *float64      `json:"pickup_lng,omitempty"`
		DeliveryLat  *float64      `json:"delivery_lat,omitempty"`
		DeliveryLng  *float64      `json:"delivery_lng,omitempty"`
		Total        int           `json:"total"`
	}{
		Customer:     customer,
		Status:       order.Status,
		CustomerID:   order.CustomerID,
		RestaurantID: order.RestaurantID,
		PickupLat:    order.PickupLat,
		PickupLng:    order.PickupLng,
		DeliveryLat:  order.DeliveryLat,
		DeliveryLng:  order.DeliveryLng,
		Total:        order.Total,
	})
	sum := sha256.Sum256(payload)
	return sum[:]
}

func scanOffer(row rowScanner) (dispatch.Offer, error) {
	var offer dispatch.Offer
	var respondedAt sql.NullTime
	if err := row.Scan(
		&offer.ID,
		&offer.OrderID,
		&offer.Round,
		&offer.RiderID,
		&offer.Status,
		&offer.DistanceKm,
		&offer.OfferedAt,
		&offer.ExpiresAt,
		&respondedAt,
	); err != nil {
		return dispatch.Offer{}, err
	}
	offer.OfferedAt = offer.OfferedAt.UTC()
	offer.ExpiresAt = offer.ExpiresAt.UTC()
	if respondedAt.Valid {
		t := respondedAt.Time.UTC()
		offer.RespondedAt = &t
	}
	return offer, nil
}

func nullInt64(value *int64) sql.NullInt64 {
	if value == nil {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: *value, Valid: true}
}

func nullFloat64(value *float64) sql.NullFloat64 {
	if value == nil {
		return sql.NullFloat64{}
	}
	return sql.NullFloat64{Float64: *value, Valid: true}
}

func equalInt64Ptr(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalFloat64Ptr(a, b *float64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func validateNewOrder(order orders.Order) error {
	order.ID = "new"
	return order.Validate()
}

func orderCustomer(order orders.Order) string {
	if strings.TrimSpace(order.Customer) != "" {
		return strings.TrimSpace(order.Customer)
	}
	return strings.TrimSpace(order.CustomerName)
}

func parseID(id string) (int64, error) {
	numericID, err := strconv.ParseInt(id, 10, 64)
	if err != nil || numericID < 1 {
		return 0, fmt.Errorf("invalid order id %q", id)
	}
	return numericID, nil
}
