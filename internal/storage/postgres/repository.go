package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed migrations/000001_orders.sql
var initialMigration string

//go:embed migrations/000002_auth.sql
var authMigration string

//go:embed migrations/000003_order_checkout.sql
var orderCheckoutMigration string

const migrationVersion = 3

type Repository struct {
	db *sql.DB
}

var _ auth.UserRepository = (*Repository)(nil)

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

func (repository *Repository) Create(ctx context.Context, order orders.Order) (orders.Order, error) {
	if order.Status == "" {
		order.Status = orders.StatusPlaced
	}
	if err := validateNewOrder(order); err != nil {
		return orders.Order{}, err
	}
	return scanOrder(repository.db.QueryRowContext(ctx,
		`INSERT INTO orders (customer, status) VALUES ($1, $2)
		 RETURNING id::text, customer, status`,
		orderCustomer(order), order.Status,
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

	result, err := tx.ExecContext(ctx,
		`INSERT INTO idempotency_keys (key, request_customer, request_status, response)
		 VALUES ($1, $2, $3, '{}'::jsonb) ON CONFLICT (key) DO NOTHING`,
		key, customer, order.Status,
	)
	if err != nil {
		return orders.Order{}, false, fmt.Errorf("claim idempotency key: %w", err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return orders.Order{}, false, fmt.Errorf("check idempotency key claim: %w", err)
	}
	if inserted == 0 {
		var priorCustomer string
		var priorStatus orders.Status
		var response []byte
		if err := tx.QueryRowContext(ctx,
			`SELECT request_customer, request_status, response
			 FROM idempotency_keys WHERE key = $1`,
			key,
		).Scan(&priorCustomer, &priorStatus, &response); err != nil {
			return orders.Order{}, false, fmt.Errorf("read idempotency key: %w", err)
		}
		if priorCustomer != customer || priorStatus != order.Status {
			return orders.Order{}, false, orders.ErrIdempotencyConflict
		}
		var priorOrder orders.Order
		if err := json.Unmarshal(response, &priorOrder); err != nil {
			return orders.Order{}, false, fmt.Errorf("decode idempotent order response: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return orders.Order{}, false, fmt.Errorf("commit idempotent order replay: %w", err)
		}
		return priorOrder, true, nil
	}

	created, err := scanOrder(tx.QueryRowContext(ctx,
		`INSERT INTO orders (customer, status) VALUES ($1, $2)
		 RETURNING id::text, customer, status`,
		customer, order.Status,
	))
	if err != nil {
		return orders.Order{}, false, err
	}
	created.CustomerName = created.Customer
	response, err := json.Marshal(created)
	if err != nil {
		return orders.Order{}, false, fmt.Errorf("encode idempotent order response: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE idempotency_keys SET response = $2::jsonb WHERE key = $1`, key, response); err != nil {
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
		`SELECT id::text, customer, status FROM orders WHERE id = $1`, numericID,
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
		`SELECT id::text, customer, status FROM orders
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
	updated, err := scanOrder(repository.db.QueryRowContext(ctx,
		`UPDATE orders SET customer = $1, status = $2, updated_at = now()
		 WHERE id = $3 AND status = $4
		 RETURNING id::text, customer, status`,
		orderCustomer(order), order.Status, numericID, expectedStatus,
	))
	if err == nil {
		return updated, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return orders.Order{}, fmt.Errorf("update order: %w", err)
	}
	if _, getErr := repository.Get(ctx, order.ID); errors.Is(getErr, orders.ErrNotFound) {
		return orders.Order{}, orders.ErrNotFound
	} else if getErr != nil {
		return orders.Order{}, getErr
	}
	return orders.Order{}, orders.ErrOrderConflict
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

type rowScanner interface {
	Scan(dest ...any) error
}

func scanOrder(row rowScanner) (orders.Order, error) {
	var order orders.Order
	if err := row.Scan(&order.ID, &order.Customer, &order.Status); err != nil {
		return orders.Order{}, fmt.Errorf("scan order: %w", err)
	}
	order.CustomerName = order.Customer
	return order, nil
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
