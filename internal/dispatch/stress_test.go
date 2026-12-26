package dispatch

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestDispatchStress100Riders200And300Orders(t *testing.T) {
	runStressScenario(t, "100_riders_200_orders_initial", 100, 2, 200, 0)
	runStressScenario(t, "100_riders_300_orders_burst", 100, 3, 300, 2*time.Millisecond)
}

func runStressScenario(t *testing.T, name string, riderCount, riderCap, orderCount int, stagger time.Duration) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		server := miniredis.RunT(t)
		client := redis.NewClient(&redis.Options{Addr: server.Addr()})
		t.Cleanup(func() { _ = client.Close() })

		var clockMu sync.Mutex
		now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		readClock := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}

		locationStore := riders.NewStoreWithClock(client, func(context.Context) (time.Time, error) {
			return readClock(), nil
		})
		orderRepo := orders.NewInMemoryRepository()
		dispatchStore := NewInMemoryStore(orderRepo)
		service, err := NewService(dispatchStore, locationStore, Config{
			RadiusKm: 10.0,
			OfferTTL: 30 * time.Second,
			Workers:  8,
			Clock:    readClock,
		})
		if err != nil {
			t.Fatalf("create dispatch service: %v", err)
		}

		lat, lng := 26.8467, 80.9462
		ctx := context.Background()
		for r := 1; r <= riderCount; r++ {
			riderID := int64(r)
			dispatchStore.SetRiderCapacity(riderID, riderCap)
			offset := float64(r%25) * 0.0005
			if err := locationStore.Ping(ctx, riderID, riders.Point{Lat: lat + offset, Lng: lng + offset}); err != nil {
				t.Fatalf("ping rider %d: %v", riderID, err)
			}
		}

		orderIDs := make([]string, orderCount)
		for i := 0; i < orderCount; i++ {
			order, err := orderRepo.Create(ctx, orders.Order{
				Customer:  fmt.Sprintf("StressCust-%d", i),
				Status:    orders.StatusReady,
				PickupLat: &lat,
				PickupLng: &lng,
			})
			if err != nil {
				t.Fatalf("create order %d: %v", i, err)
			}
			orderIDs[i] = order.ID
		}

		started := time.Now()
		var wg sync.WaitGroup
		var offered atomic.Int64
		var accepted atomic.Int64
		var expiredCount atomic.Int64
		var doubleAssign atomic.Int64
		var retries atomic.Int64
		var failedJobs atomic.Int64

		start := make(chan struct{})
		for idx, oid := range orderIDs {
			wg.Add(1)
			go func(index int, orderID string) {
				defer wg.Done()
				<-start
				if stagger > 0 {
					time.Sleep(time.Duration(index%50) * stagger)
				}
				offer, dispatchErr := service.DispatchOrder(ctx, orderID)
				if dispatchErr != nil {
					if dispatchErr != ErrNoAvailableRiders {
						failedJobs.Add(1)
					}
					return
				}
				offered.Add(1)

				// Simulate 10% expired/missed offers that must fall back to another rider,
				// plus simultaneous competing accepts on the same offer.
				if index%10 == 0 {
					if _, decErr := service.DeclineOffer(ctx, offer.ID, offer.RiderID); decErr == nil {
						retries.Add(1)
						expiredCount.Add(1)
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

		// Verify strict invariants across all riders and orders.
		riderLoads := make(map[int64]int)
		assignedOrders := 0
		for _, order := range orderRepo.All() {
			if order.RiderID != nil {
				assignedOrders++
				riderLoads[*order.RiderID]++
			}
		}
		capacityViolations := 0
		for _, load := range riderLoads {
			if load > riderCap {
				capacityViolations++
			}
		}

		t.Logf("stress=%s elapsed=%s offered=%d accepted=%d assignedOrders=%d expiredOrDeclined=%d retries=%d failedJobs=%d doubleAssignments=%d capacityViolations=%d",
			name, elapsed, offered.Load(), accepted.Load(), assignedOrders, expiredCount.Load(), retries.Load(), failedJobs.Load(), doubleAssign.Load(), capacityViolations)

		if doubleAssign.Load() != 0 {
			t.Fatalf("double assignments = %d, want 0", doubleAssign.Load())
		}
		if capacityViolations != 0 {
			t.Fatalf("capacity violations = %d, want 0", capacityViolations)
		}
		if failedJobs.Load() != 0 {
			t.Fatalf("failed jobs = %d, want 0", failedJobs.Load())
		}
		if int64(assignedOrders) != accepted.Load() {
			t.Fatalf("assignedOrders (%d) != accepted (%d)", assignedOrders, accepted.Load())
		}
	})
}
