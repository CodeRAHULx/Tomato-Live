package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
)

func TestRepositoryPersistenceAndConcurrency(t *testing.T) {
	databaseURL := os.Getenv("POSTGRES_TEST_URL")
	if databaseURL == "" {
		t.Skip("POSTGRES_TEST_URL is not configured")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := Open(ctx, databaseURL)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
	})
	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("repeat migration: %v", err)
	}

	repository := NewRepository(db)
	key := fmt.Sprintf("repository-test-%d", time.Now().UnixNano())
	var createdIDs []string
	t.Cleanup(func() {
		for _, id := range createdIDs {
			if _, err := db.ExecContext(context.Background(), `DELETE FROM orders WHERE id = $1`, id); err != nil {
				t.Errorf("clean up order %s: %v", id, err)
			}
		}
		if _, err := db.ExecContext(context.Background(), `DELETE FROM idempotency_keys WHERE key = $1`, key); err != nil {
			t.Errorf("clean up idempotency key: %v", err)
		}
	})

	created, replayed, err := repository.CreateIdempotent(ctx, key, orders.Order{Customer: "Alice"})
	if err != nil {
		t.Fatalf("create order: %v", err)
	}
	if replayed {
		t.Fatal("first create was marked as a replay")
	}
	createdIDs = append(createdIDs, created.ID)

	replay, replayed, err := repository.CreateIdempotent(ctx, key, orders.Order{Customer: "Alice"})
	if err != nil {
		t.Fatalf("replay create: %v", err)
	}
	if !replayed || replay.ID != created.ID {
		t.Fatalf("replay = (%+v, %t), want original order %q", replay, replayed, created.ID)
	}
	if _, _, err := repository.CreateIdempotent(ctx, key, orders.Order{Customer: "Bob"}); !errors.Is(err, orders.ErrIdempotencyConflict) {
		t.Fatalf("conflicting replay error = %v, want %v", err, orders.ErrIdempotencyConflict)
	}

	for _, customer := range []string{"Bob", "Carol"} {
		order, err := repository.Create(ctx, orders.Order{Customer: customer})
		if err != nil {
			t.Fatalf("create paginated order: %v", err)
		}
		createdIDs = append(createdIDs, order.ID)
	}
	firstID, err := strconv.ParseInt(created.ID, 10, 64)
	if err != nil {
		t.Fatalf("parse created order ID: %v", err)
	}
	page, err := repository.List(ctx, firstID-1, 2)
	if err != nil {
		t.Fatalf("list first page: %v", err)
	}
	if len(page) != 3 || page[0].ID != created.ID {
		t.Fatalf("first page = %+v, want two rows and one lookahead beginning with %q", page, created.ID)
	}

	updated := created
	updated.Status = orders.StatusAccepted
	if _, err := repository.Update(ctx, updated, orders.StatusPlaced); err != nil {
		t.Fatalf("advance order status: %v", err)
	}
	stale := created
	stale.Status = orders.StatusCancelled
	if _, err := repository.Update(ctx, stale, orders.StatusPlaced); !errors.Is(err, orders.ErrOrderConflict) {
		t.Fatalf("stale update error = %v, want %v", err, orders.ErrOrderConflict)
	}

	if err := repository.Delete(ctx, created.ID); err != nil {
		t.Fatalf("delete order: %v", err)
	}
	if _, err := repository.Get(ctx, created.ID); !errors.Is(err, orders.ErrNotFound) {
		t.Fatalf("get deleted order error = %v, want %v", err, orders.ErrNotFound)
	}
	replayAfterDelete, replayed, err := repository.CreateIdempotent(ctx, key, orders.Order{Customer: "Alice"})
	if err != nil || !replayed || replayAfterDelete.ID != created.ID {
		t.Fatalf("replay after delete = (%+v, %t, %v), want original response", replayAfterDelete, replayed, err)
	}
}

func TestAuthSchemaConstraints(t *testing.T) {
	databaseURL := os.Getenv("POSTGRES_TEST_URL")
	if databaseURL == "" {
		t.Skip("POSTGRES_TEST_URL is not configured")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := Open(ctx, databaseURL)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
	})
	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}

	repository := NewRepository(db)
	email := fmt.Sprintf("auth-schema-%d@example.test", time.Now().UnixNano())
	user, err := repository.CreateRider(ctx, email, "not-a-real-bcrypt-hash", 4)
	if err != nil {
		t.Fatalf("create rider user: %v", err)
	}
	userID := user.ID
	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), `DELETE FROM users WHERE id = $1`, userID); err != nil {
			t.Errorf("clean up test user: %v", err)
		}
	})

	var capacity int
	if err := db.QueryRowContext(ctx,
		`SELECT capacity FROM riders WHERE user_id = $1`,
		userID,
	).Scan(&capacity); err != nil {
		t.Fatalf("insert rider: %v", err)
	}
	if capacity != 4 {
		t.Fatalf("rider capacity = %d, want 4", capacity)
	}
	loadedUser, err := repository.GetUserByEmail(ctx, strings.ToUpper(email))
	if err != nil || loadedUser.ID != userID || loadedUser.Role != auth.RoleRider {
		t.Fatalf("loaded user = (%+v, %v), want original rider", loadedUser, err)
	}
	if _, err := repository.CreateUser(ctx, strings.ToUpper(email), "not-a-real-bcrypt-hash", auth.RoleCustomer); !errors.Is(err, auth.ErrEmailExists) {
		t.Fatalf("duplicate user error = %v, want %v", err, auth.ErrEmailExists)
	}
	if _, err := db.ExecContext(ctx, `UPDATE riders SET capacity = 0 WHERE user_id = $1`, userID); err == nil {
		t.Fatal("rider capacity 0 was accepted")
	}
	if _, err := db.ExecContext(ctx,
		`INSERT INTO users (email, password_hash, role) VALUES ($1, $2, $3)`,
		email+"-invalid-role", "not-a-real-bcrypt-hash", "superuser",
	); err == nil {
		t.Fatal("unsupported user role was accepted")
	}
	if _, err := db.ExecContext(ctx,
		`INSERT INTO users (email, password_hash, role) VALUES ($1, $2, $3)`,
		strings.ToUpper(email), "not-a-real-bcrypt-hash", "customer",
	); err == nil {
		t.Fatal("case-insensitive duplicate email was accepted")
	}

	adminEmail := fmt.Sprintf("auth-admin-%d@example.test", time.Now().UnixNano())
	if err := repository.SeedAdmin(ctx, adminEmail, "not-a-real-bcrypt-hash"); err != nil {
		t.Fatalf("seed admin: %v", err)
	}
	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), `DELETE FROM users WHERE email = $1`, adminEmail); err != nil {
			t.Errorf("clean up admin: %v", err)
		}
	})
	if err := repository.SeedAdmin(ctx, adminEmail, "another-test-hash"); err != nil {
		t.Fatalf("seed existing admin again: %v", err)
	}
	var adminCount int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM users WHERE lower(email) = lower($1)`, adminEmail).Scan(&adminCount); err != nil {
		t.Fatalf("count seeded admin: %v", err)
	}
	if adminCount != 1 {
		t.Fatalf("admin count = %d, want 1", adminCount)
	}
	if err := repository.SeedAdmin(ctx, email, "not-a-real-bcrypt-hash"); !errors.Is(err, auth.ErrAdminConflict) {
		t.Fatalf("admin seed collision error = %v, want %v", err, auth.ErrAdminConflict)
	}
}
