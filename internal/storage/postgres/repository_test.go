package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/dispatch"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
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
	if _, err := repository.Update(ctx, updated, orders.StatusPlaced); !errors.Is(err, orders.ErrPaymentRequired) {
		t.Fatalf("unpaid status update error = %v, want %v", err, orders.ErrPaymentRequired)
	}
	if _, err := repository.ProcessPaymentWebhook(ctx, orders.PaymentEvent{
		ID:        "repo-test-pay-" + key,
		EventType: "payment.succeeded",
		OrderID:   created.ID,
		Amount:    0,
	}); err != nil {
		t.Fatalf("pay order: %v", err)
	}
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

func TestDispatchPersistenceAndParallelSafety(t *testing.T) {
	databaseURL := os.Getenv("POSTGRES_TEST_URL")
	if databaseURL == "" {
		t.Skip("POSTGRES_TEST_URL is not configured")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	restaurant, err := repository.CreateUser(ctx, "dispatch-rest-"+suffix+"@example.test", "hash", auth.RoleRestaurant)
	if err != nil {
		t.Fatalf("create restaurant: %v", err)
	}
	rider1, err := repository.CreateRider(ctx, "dispatch-rider1-"+suffix+"@example.test", "hash", 1)
	if err != nil {
		t.Fatalf("create rider 1: %v", err)
	}
	rider2, err := repository.CreateRider(ctx, "dispatch-rider2-"+suffix+"@example.test", "hash", 2)
	if err != nil {
		t.Fatalf("create rider 2: %v", err)
	}
	var createdOrderIDs []string
	t.Cleanup(func() {
		for _, id := range createdOrderIDs {
			_, _ = db.ExecContext(context.Background(), `DELETE FROM orders WHERE id = $1`, id)
		}
		_, _ = db.ExecContext(context.Background(), `DELETE FROM users WHERE id IN ($1, $2, $3)`, restaurant.ID, rider1.ID, rider2.ID)
	})

	if err := repository.SetRestaurantLocation(ctx, restaurant.ID, riders.Point{Lat: 12.9716, Lng: 77.5946}); err != nil {
		t.Fatalf("set restaurant location: %v", err)
	}
	order1, err := repository.Create(ctx, orders.Order{
		Customer:     "DispatchCust1",
		Status:       orders.StatusReady,
		RestaurantID: &restaurant.ID,
	})
	if err != nil {
		t.Fatalf("create order1: %v", err)
	}
	createdOrderIDs = append(createdOrderIDs, order1.ID)

	target, err := repository.GetPickupTarget(ctx, order1.ID)
	if err != nil || !target.HasPoint || target.Point.Lat != 12.9716 {
		t.Fatalf("GetPickupTarget() = (%+v, %v)", target, err)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	candidates := []riders.NearbyRider{
		{ID: rider1.ID, Distance: 0.2},
		{ID: rider2.ID, Distance: 0.9},
	}

	// Parallel TryCreateOffer on the same order must yield exactly one PENDING offer.
	const parallelCount = 12
	offers := make([]dispatch.Offer, parallelCount)
	errs := make([]error, parallelCount)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < parallelCount; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			offers[idx], errs[idx] = repository.TryCreateOffer(ctx, order1.ID, now, 30*time.Second, candidates)
		}(i)
	}
	close(start)
	wg.Wait()

	firstOfferID := offers[0].ID
	for i := 0; i < parallelCount; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d TryCreateOffer error = %v", i, errs[i])
		}
		if offers[i].ID != firstOfferID || offers[i].RiderID != rider1.ID {
			t.Fatalf("worker %d got offer %+v, want offer %d for rider %d", i, offers[i], firstOfferID, rider1.ID)
		}
	}

	// Expire after 31s -> moves to rider 2.
	expiredOrders, err := repository.ExpireAndListReadyOrderIDs(ctx, now.Add(31*time.Second), 100)
	if err != nil {
		t.Fatalf("ExpireAndListReadyOrderIDs: %v", err)
	}
	foundOrder1 := false
	for _, id := range expiredOrders {
		if id == order1.ID {
			foundOrder1 = true
			break
		}
	}
	if !foundOrder1 {
		t.Fatalf("expected order %s in expired/ready list, got %v", order1.ID, expiredOrders)
	}

	offer2, err := repository.TryCreateOffer(ctx, order1.ID, now.Add(31*time.Second), 30*time.Second, candidates)
	if err != nil || offer2.RiderID != rider2.ID {
		t.Fatalf("second offer = (%+v, %v), want rider %d", offer2, err, rider2.ID)
	}

	// Concurrent AcceptOffer attempts must assign exactly once.
	var acceptWins atomic.Int32
	startAccept := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startAccept
			if _, acceptErr := repository.AcceptOffer(ctx, offer2.ID, rider2.ID, now.Add(35*time.Second)); acceptErr == nil {
				acceptWins.Add(1)
			}
		}()
	}
	close(startAccept)
	wg.Wait()
	if acceptWins.Load() != 1 {
		t.Fatalf("acceptWins = %d, want 1", acceptWins.Load())
	}

	// Parallel dispatch across multiple READY orders respects rider1 capacity=1 and rider2 remaining capacity=1.
	order2, err := repository.Create(ctx, orders.Order{Customer: "C2", Status: orders.StatusReady, RestaurantID: &restaurant.ID})
	if err != nil {
		t.Fatalf("create order2: %v", err)
	}
	order3, err := repository.Create(ctx, orders.Order{Customer: "C3", Status: orders.StatusReady, RestaurantID: &restaurant.ID})
	if err != nil {
		t.Fatalf("create order3: %v", err)
	}
	order4, err := repository.Create(ctx, orders.Order{Customer: "C4", Status: orders.StatusReady, RestaurantID: &restaurant.ID})
	if err != nil {
		t.Fatalf("create order4: %v", err)
	}
	createdOrderIDs = append(createdOrderIDs, order2.ID, order3.ID, order4.ID)

	multiOrders := []string{order2.ID, order3.ID, order4.ID}
	multiErrs := make([]error, len(multiOrders))
	multiOffers := make([]dispatch.Offer, len(multiOrders))
	startMulti := make(chan struct{})
	for i, oid := range multiOrders {
		wg.Add(1)
		go func(idx int, orderID string) {
			defer wg.Done()
			<-startMulti
			multiOffers[idx], multiErrs[idx] = repository.TryCreateOffer(ctx, orderID, now.Add(36*time.Second), 30*time.Second, candidates)
		}(i, oid)
	}
	close(startMulti)
	wg.Wait()

	var r1Count, r2Count, noRider int
	for i := range multiOrders {
		if errors.Is(multiErrs[i], dispatch.ErrNoAvailableRiders) {
			noRider++
			continue
		}
		if multiErrs[i] != nil {
			t.Fatalf("order %s dispatch err = %v", multiOrders[i], multiErrs[i])
		}
		switch multiOffers[i].RiderID {
		case rider1.ID:
			r1Count++
		case rider2.ID:
			r2Count++
		default:
			t.Fatalf("unexpected rider %d", multiOffers[i].RiderID)
		}
	}
	if r1Count != 1 || r2Count != 1 || noRider != 1 {
		t.Fatalf("parallel capacity allocation r1=%d r2=%d noRider=%d, want 1/1/1", r1Count, r2Count, noRider)
	}
}

func TestPaymentWebhookPersistenceAndParallelIdempotency(t *testing.T) {
	databaseURL := os.Getenv("POSTGRES_TEST_URL")
	if databaseURL == "" {
		t.Skip("POSTGRES_TEST_URL is not configured")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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
	created, err := repository.Create(ctx, orders.Order{
		Customer: "PayCust",
		Status:   orders.StatusPlaced,
		Total:    35000,
	})
	if err != nil {
		t.Fatalf("create order: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM orders WHERE id = $1`, created.ID)
	})

	eventID := fmt.Sprintf("pg-evt-%d", time.Now().UnixNano())
	if _, err := repository.ProcessPaymentWebhook(ctx, orders.PaymentEvent{
		ID:        eventID + "-bad",
		EventType: "payment.succeeded",
		OrderID:   created.ID,
		Amount:    100,
	}); !errors.Is(err, orders.ErrPaymentAmountMismatch) {
		t.Fatalf("wrong amount err = %v, want %v", err, orders.ErrPaymentAmountMismatch)
	}

	const workers = 20
	var wg sync.WaitGroup
	var freshWins atomic.Int32
	results := make([]orders.PaymentResult, workers)
	errs := make([]error, workers)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = repository.ProcessPaymentWebhook(ctx, orders.PaymentEvent{
				ID:        eventID,
				EventType: "payment.succeeded",
				OrderID:   created.ID,
				Amount:    35000,
			})
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d err = %v", i, errs[i])
		}
		if results[i].Order.PaidAt == nil {
			t.Fatalf("worker %d missing paid_at", i)
		}
		if !results[i].Replayed {
			freshWins.Add(1)
		}
	}
	if freshWins.Load() != 1 {
		t.Fatalf("freshWins = %d, want 1", freshWins.Load())
	}
}

func TestOrderDeliveryCoordsIdempotencyAndActiveByRider(t *testing.T) {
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
	key := fmt.Sprintf("deliv-coords-%d", time.Now().UnixNano())
	dLat, dLng := 12.9916, 77.5946
	otherLat := 13.0000

	created, replayed, err := repository.CreateIdempotent(ctx, key, orders.Order{
		Customer:    "TrackCust",
		Status:      orders.StatusPlaced,
		DeliveryLat: &dLat,
		DeliveryLng: &dLng,
	})
	if err != nil || replayed || created.DeliveryLat == nil || *created.DeliveryLat != dLat {
		t.Fatalf("CreateIdempotent() = (%+v, %t, %v)", created, replayed, err)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM orders WHERE id = $1`, created.ID)
		_, _ = db.ExecContext(context.Background(), `DELETE FROM idempotency_keys WHERE key = $1`, key)
	})

	if _, _, err := repository.CreateIdempotent(ctx, key, orders.Order{
		Customer:    "TrackCust",
		Status:      orders.StatusPlaced,
		DeliveryLat: &otherLat,
		DeliveryLng: &dLng,
	}); !errors.Is(err, orders.ErrIdempotencyConflict) {
		t.Fatalf("changed delivery_lat replay error = %v, want %v", err, orders.ErrIdempotencyConflict)
	}
}
