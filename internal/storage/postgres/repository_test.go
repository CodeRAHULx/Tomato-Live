package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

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
