package postgres

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/dispatch"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
	"github.com/redis/go-redis/v9"
)

func TestPostgresDispatchStress100Riders200And300Orders(t *testing.T) {
	databaseURL := os.Getenv("POSTGRES_TEST_URL")
	redisURL := os.Getenv("REDIS_TEST_URL")
	if databaseURL == "" || redisURL == "" {
		t.Skip("POSTGRES_TEST_URL and REDIS_TEST_URL are required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	db, err := Open(ctx, databaseURL)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	locationStore, err := riders.Open(redisURL)
	if err != nil {
		t.Fatalf("open test redis: %v", err)
	}
	t.Cleanup(func() { _ = locationStore.Close() })

	repository := NewRepository(db)
	service, err := dispatch.NewService(repository, locationStore, dispatch.Config{
		RadiusKm:      10.0,
		OfferTTL:      30 * time.Second,
		MaxCandidates: 100,
		Workers:       8,
	})
	if err != nil {
		t.Fatalf("create dispatch service: %v", err)
	}

	const (
		riderCount = 100
		riderCap   = 3
		orderCount = 200
	)
	lat, lng := 26.8467, 80.9462
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())

	riderIDs := make([]int64, 0, riderCount)
	redisOpts, _ := redis.ParseURL(redisURL)
	rawRedis := redis.NewClient(redisOpts)
	t.Cleanup(func() { _ = rawRedis.Close() })

	for i := 0; i < riderCount; i++ {
		u, err := repository.CreateRider(ctx, fmt.Sprintf("pg-stress-rider-%s-%d@example.test", suffix, i), "hash", riderCap)
		if err != nil {
			t.Fatalf("create rider %d: %v", i, err)
		}
		riderIDs = append(riderIDs, u.ID)
		offset := float64(i%20) * 0.0004
		if err := locationStore.Ping(ctx, u.ID, riders.Point{Lat: lat + offset, Lng: lng + offset}); err != nil {
			t.Fatalf("ping rider %d: %v", u.ID, err)
		}
	}

	orderIDs := make([]string, 0, orderCount)
	for i := 0; i < orderCount; i++ {
		ord, err := repository.Create(ctx, orders.Order{
			Customer:  fmt.Sprintf("PGStress-%s-%d", suffix, i),
			Status:    orders.StatusReady,
			PickupLat: &lat,
			PickupLng: &lng,
		})
		if err != nil {
			t.Fatalf("create order %d: %v", i, err)
		}
		orderIDs = append(orderIDs, ord.ID)
	}

	t.Cleanup(func() {
		cleanupCtx := context.Background()
		for _, oid := range orderIDs {
			_, _ = db.ExecContext(cleanupCtx, `DELETE FROM orders WHERE id = $1`, oid)
		}
		for _, rid := range riderIDs {
			_, _ = db.ExecContext(cleanupCtx, `DELETE FROM users WHERE id = $1`, rid)
			_ = rawRedis.ZRem(cleanupCtx, riders.LastSeenKey, fmt.Sprintf("%d", rid)).Err()
			_ = rawRedis.ZRem(cleanupCtx, riders.GeoKey, fmt.Sprintf("%d", rid)).Err()
		}
	})

	started := time.Now()
	var wg sync.WaitGroup
	var accepted atomic.Int64
	var doubleAssign atomic.Int64
	var failedJobs atomic.Int64
	start := make(chan struct{})

	for idx, oid := range orderIDs {
		wg.Add(1)
		go func(index int, orderID string) {
			defer wg.Done()
			<-start
			offer, dispatchErr := service.DispatchOrder(ctx, orderID)
			if dispatchErr != nil {
				if dispatchErr != dispatch.ErrNoAvailableRiders {
					failedJobs.Add(1)
				}
				return
			}
			var acceptWG sync.WaitGroup
			var localWins atomic.Int64
			for j := 0; j < 2; j++ {
				acceptWG.Add(1)
				go func() {
					defer acceptWG.Done()
					if _, accErr := service.AcceptOffer(ctx, offer.ID, offer.RiderID); accErr == nil {
						localWins.Add(1)
						accepted.Add(1)
					}
				}()
			}
			acceptWG.Wait()
			if localWins.Load() > 1 {
				doubleAssign.Add(localWins.Load() - 1)
			}
		}(idx, oid)
	}
	close(start)
	wg.Wait()
	elapsed := time.Since(started)

	// Verify DB-level capacity and single-rider invariants.
	var capacityViolations int
	for _, rid := range riderIDs {
		var count int
		if err := db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM orders WHERE rider_id = $1 AND status IN ('READY', 'PICKED_UP')`,
			rid,
		).Scan(&count); err != nil {
			t.Fatalf("count rider %d orders: %v", rid, err)
		}
		if count > riderCap {
			capacityViolations++
		}
	}

	var multiAccepted int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM (
		     SELECT order_id FROM dispatch_offers
		     WHERE status = 'ACCEPTED'
		     GROUP BY order_id HAVING COUNT(*) > 1
		 ) sub`,
	).Scan(&multiAccepted); err != nil {
		t.Fatalf("check multi-accepted offers: %v", err)
	}

	t.Logf("postgres stress 100 riders / 200 orders: elapsed=%s accepted=%d failedJobs=%d doubleAssign=%d multiAccepted=%d capacityViolations=%d",
		elapsed, accepted.Load(), failedJobs.Load(), doubleAssign.Load(), multiAccepted, capacityViolations)

	if doubleAssign.Load() != 0 || multiAccepted != 0 {
		t.Fatalf("double assignments=%d multiAccepted=%d, want 0/0", doubleAssign.Load(), multiAccepted)
	}
	if capacityViolations != 0 {
		t.Fatalf("capacity violations = %d, want 0", capacityViolations)
	}
	if failedJobs.Load() != 0 {
		t.Fatalf("failed jobs = %d, want 0", failedJobs.Load())
	}
	_ = auth.RoleRider
}

func TestPostgresReadyToOfferLatency100Riders300Orders(t *testing.T) {
	databaseURL := os.Getenv("POSTGRES_TEST_URL")
	redisURL := os.Getenv("REDIS_TEST_URL")
	if databaseURL == "" || redisURL == "" {
		t.Skip("POSTGRES_TEST_URL and REDIS_TEST_URL are required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	db, err := Open(ctx, databaseURL)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	locationStore, err := riders.Open(redisURL)
	if err != nil {
		t.Fatalf("open test redis: %v", err)
	}
	t.Cleanup(func() { _ = locationStore.Close() })

	repository := NewRepository(db)
	service, err := dispatch.NewService(repository, locationStore, dispatch.Config{
		RadiusKm:      10.0,
		OfferTTL:      30 * time.Second,
		MaxCandidates: 100,
		Workers:       8,
	})
	if err != nil {
		t.Fatalf("create dispatch service: %v", err)
	}

	const (
		riderCount = 100
		riderCap   = 3
		orderCount = 300
	)
	lat, lng := 26.8467, 80.9462
	suffix := fmt.Sprintf("lat-%d", time.Now().UnixNano())

	redisOpts, _ := redis.ParseURL(redisURL)
	rawRedis := redis.NewClient(redisOpts)
	t.Cleanup(func() { _ = rawRedis.Close() })

	riderIDs := make([]int64, 0, riderCount)
	for i := 0; i < riderCount; i++ {
		u, err := repository.CreateRider(ctx, fmt.Sprintf("%s-rider-%d@example.test", suffix, i), "hash", riderCap)
		if err != nil {
			t.Fatalf("create rider %d: %v", i, err)
		}
		riderIDs = append(riderIDs, u.ID)
		offset := float64(i%20) * 0.0004
		if err := locationStore.Ping(ctx, u.ID, riders.Point{Lat: lat + offset, Lng: lng + offset}); err != nil {
			t.Fatalf("ping rider %d: %v", u.ID, err)
		}
	}

	orderIDs := make([]string, 0, orderCount)
	for i := 0; i < orderCount; i++ {
		ord, err := repository.Create(ctx, orders.Order{
			Customer:  fmt.Sprintf("%s-cust-%d", suffix, i),
			Status:    orders.StatusReady,
			PickupLat: &lat,
			PickupLng: &lng,
		})
		if err != nil {
			t.Fatalf("create order %d: %v", i, err)
		}
		orderIDs = append(orderIDs, ord.ID)
	}

	t.Cleanup(func() {
		cleanupCtx := context.Background()
		for _, oid := range orderIDs {
			_, _ = db.ExecContext(cleanupCtx, `DELETE FROM orders WHERE id = $1`, oid)
		}
		for _, rid := range riderIDs {
			_, _ = db.ExecContext(cleanupCtx, `DELETE FROM users WHERE id = $1`, rid)
			_ = rawRedis.ZRem(cleanupCtx, riders.LastSeenKey, fmt.Sprintf("%d", rid)).Err()
			_ = rawRedis.ZRem(cleanupCtx, riders.GeoKey, fmt.Sprintf("%d", rid)).Err()
		}
	})

	// Optional pacing to spread 300 orders across a window (e.g. "120s").
	spread := time.Duration(0)
	if raw := os.Getenv("DISPATCH_LATENCY_SPREAD"); raw != "" {
		parsed, parseErr := time.ParseDuration(raw)
		if parseErr != nil {
			t.Fatalf("invalid DISPATCH_LATENCY_SPREAD: %v", parseErr)
		}
		spread = parsed
	}
	interval := time.Duration(0)
	if spread > 0 && orderCount > 1 {
		interval = spread / (orderCount - 1)
	}

	latencies := make([]time.Duration, 0, orderCount)
	var latMu sync.Mutex
	var offered atomic.Int64
	var noRider atomic.Int64
	var failed atomic.Int64

	var wg sync.WaitGroup
	suiteStart := time.Now()
	for i, oid := range orderIDs {
		if interval > 0 && i > 0 {
			targetTime := suiteStart.Add(time.Duration(i) * interval)
			if wait := time.Until(targetTime); wait > 0 {
				time.Sleep(wait)
			}
		}
		// Keep riders fresh during long spread runs (Redis online window is 60s).
		if spread > 30*time.Second && i > 0 && i%50 == 0 {
			for idx, rid := range riderIDs {
				offset := float64(idx%20) * 0.0004
				_ = locationStore.Ping(ctx, rid, riders.Point{Lat: lat + offset, Lng: lng + offset})
			}
		}

		wg.Add(1)
		go func(orderID string) {
			defer wg.Done()
			readyAt := time.Now()
			_, err := service.DispatchOrder(ctx, orderID)
			elapsed := time.Since(readyAt)
			if err != nil {
				if err == dispatch.ErrNoAvailableRiders {
					noRider.Add(1)
				} else {
					failed.Add(1)
				}
				return
			}
			offered.Add(1)
			latMu.Lock()
			latencies = append(latencies, elapsed)
			latMu.Unlock()
		}(oid)
	}
	wg.Wait()
	totalElapsed := time.Since(suiteStart)

	if failed.Load() != 0 {
		t.Fatalf("failed dispatches = %d, want 0", failed.Load())
	}
	if len(latencies) == 0 {
		t.Fatal("no offers created")
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := latencies[len(latencies)/2]
	p95Idx := (len(latencies)*95 - 1) / 100
	if p95Idx < 0 {
		p95Idx = 0
	}
	p95 := latencies[p95Idx]
	maxLat := latencies[len(latencies)-1]

	t.Logf("READY->offer latency (spread=%s, total=%s, offered=%d, noRider=%d, failed=%d): median=%s p95=%s max=%s",
		spread, totalElapsed, offered.Load(), noRider.Load(), failed.Load(), p50, p95, maxLat)

	var capacityViolations int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM (
		     SELECT r.user_id
		     FROM riders r
		     LEFT JOIN dispatch_offers d ON d.rider_id = r.user_id AND d.status = 'PENDING' AND d.expires_at > now()
		     GROUP BY r.user_id, r.capacity
		     HAVING COUNT(d.id) > r.capacity
		 ) v`,
	).Scan(&capacityViolations); err != nil {
		t.Fatalf("check capacity violations: %v", err)
	}
	if capacityViolations != 0 {
		t.Fatalf("capacity violations = %d, want 0", capacityViolations)
	}
}
