package dispatch

import (
	"context"
	"errors"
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

func newTestHarness(t *testing.T, radiusKm float64, ttl time.Duration) (
	*Service,
	*orders.InMemoryRepository,
	*InMemoryStore,
	*riders.Store,
	*time.Time,
	*sync.Mutex,
) {
	t.Helper()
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
		RadiusKm: radiusKm,
		OfferTTL: ttl,
		Clock:    readClock,
	})
	if err != nil {
		t.Fatalf("create dispatch service: %v", err)
	}
	return service, orderRepo, dispatchStore, locationStore, &now, &clockMu
}

func TestNearestAvailableRiderInRadiusAndTimeoutMovesToNext(t *testing.T) {
	service, orderRepo, _, locationStore, now, clockMu := newTestHarness(t, 5.0, 30*time.Second)
	ctx := context.Background()

	restaurantID := int64(100)
	if err := service.SetRestaurantLocation(ctx, restaurantID, riders.Point{Lat: 12.9716, Lng: 77.5946}); err != nil {
		t.Fatalf("set restaurant location: %v", err)
	}

	// Rider 1 (~0.2 km), Rider 2 (~1.1 km), Rider 3 (~15 km outside 5 km radius).
	if err := locationStore.Ping(ctx, 1, riders.Point{Lat: 12.9730, Lng: 77.5950}); err != nil {
		t.Fatalf("ping rider 1: %v", err)
	}
	if err := locationStore.Ping(ctx, 2, riders.Point{Lat: 12.9810, Lng: 77.5946}); err != nil {
		t.Fatalf("ping rider 2: %v", err)
	}
	if err := locationStore.Ping(ctx, 3, riders.Point{Lat: 13.1000, Lng: 77.5946}); err != nil {
		t.Fatalf("ping rider 3: %v", err)
	}

	order, err := orderRepo.Create(ctx, orders.Order{
		Customer:     "Alice",
		Status:       orders.StatusReady,
		RestaurantID: &restaurantID,
	})
	if err != nil {
		t.Fatalf("create ready order: %v", err)
	}

	offer1, err := service.DispatchOrder(ctx, order.ID)
	if err != nil {
		t.Fatalf("dispatch order: %v", err)
	}
	if offer1.RiderID != 1 || offer1.Status != OfferPending {
		t.Fatalf("first offer = %+v, want pending offer for nearest rider 1", offer1)
	}

	// Before 30s expires (29s), offer stays with rider 1.
	clockMu.Lock()
	*now = now.Add(29 * time.Second)
	clockMu.Unlock()
	if err := service.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending at 29s: %v", err)
	}
	state, err := service.GetOrderDispatch(ctx, order.ID)
	if err != nil {
		t.Fatalf("get order dispatch: %v", err)
	}
	if len(state.Offers) != 1 || state.Offers[0].Status != OfferPending || state.Offers[0].RiderID != 1 {
		t.Fatalf("offers at 29s = %+v, want 1 pending offer for rider 1", state.Offers)
	}

	// After 30s, rider 1 expires and dispatch moves to rider 2.
	clockMu.Lock()
	*now = now.Add(2 * time.Second)
	clockMu.Unlock()
	if err := service.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending at 31s: %v", err)
	}

	if _, err := service.AcceptOffer(ctx, offer1.ID, 1); !errors.Is(err, ErrOfferExpired) {
		t.Fatalf("late accept error = %v, want %v", err, ErrOfferExpired)
	}

	state, err = service.GetOrderDispatch(ctx, order.ID)
	if err != nil {
		t.Fatalf("get order dispatch after expiry: %v", err)
	}
	if len(state.Offers) != 2 {
		t.Fatalf("offer count = %d, want 2; offers = %+v", len(state.Offers), state.Offers)
	}
	if state.Offers[0].Status != OfferExpired || state.Offers[1].RiderID != 2 || state.Offers[1].Status != OfferPending {
		t.Fatalf("offers after 31s = %+v, want rider 1 EXPIRED and rider 2 PENDING", state.Offers)
	}

	// Rider 2 accepts within 30s.
	clockMu.Lock()
	*now = now.Add(10 * time.Second)
	clockMu.Unlock()
	accepted, err := service.AcceptOffer(ctx, state.Offers[1].ID, 2)
	if err != nil {
		t.Fatalf("rider 2 accept: %v", err)
	}
	if accepted.Order.RiderID == nil || *accepted.Order.RiderID != 2 || accepted.Offer.Status != OfferAccepted {
		t.Fatalf("accepted result = %+v, want rider 2 assigned", accepted)
	}

	// Outside-radius rider 3 is never offered even if rider 2 didn't accept: verify with a new order after rider 1 & 2 decline.
	order2, err := orderRepo.Create(ctx, orders.Order{
		Customer:     "Bob",
		Status:       orders.StatusReady,
		RestaurantID: &restaurantID,
	})
	if err != nil {
		t.Fatalf("create second order: %v", err)
	}
	offer2, err := service.DispatchOrder(ctx, order2.ID)
	if err != nil {
		t.Fatalf("dispatch order2: %v", err)
	}
	decline1, err := service.DeclineOffer(ctx, offer2.ID, offer2.RiderID)
	if err != nil {
		t.Fatalf("decline first offer for order2: %v", err)
	}
	if decline1.NextOffer == nil {
		t.Fatal("expected immediate fallback offer after decline")
	}
	decline2, err := service.DeclineOffer(ctx, decline1.NextOffer.ID, decline1.NextOffer.RiderID)
	if err != nil {
		t.Fatalf("decline second offer for order2: %v", err)
	}
	if decline2.NextOffer != nil {
		t.Fatalf("unexpected offer to out-of-radius rider: %+v", decline2.NextOffer)
	}
}

func TestParallelDispatchNeverAssignsTwoRidersToOneOrder(t *testing.T) {
	service, orderRepo, dispatchStore, locationStore, _, _ := newTestHarness(t, 5.0, 30*time.Second)
	ctx := context.Background()

	lat, lng := 12.9716, 77.5946
	for riderID := int64(1); riderID <= 5; riderID++ {
		dispatchStore.SetRiderCapacity(riderID, 5)
		if err := locationStore.Ping(ctx, riderID, riders.Point{
			Lat: lat + float64(riderID)*0.001,
			Lng: lng,
		}); err != nil {
			t.Fatalf("ping rider %d: %v", riderID, err)
		}
	}

	order, err := orderRepo.Create(ctx, orders.Order{
		Customer:  "ParallelCustomer",
		Status:    orders.StatusReady,
		PickupLat: &lat,
		PickupLng: &lng,
	})
	if err != nil {
		t.Fatalf("create order: %v", err)
	}

	const workers = 30
	offers := make([]Offer, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			offers[idx], errs[idx] = service.DispatchOrder(ctx, order.ID)
		}(i)
	}
	close(start)
	wg.Wait()

	var firstOfferID int64
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d dispatch error = %v", i, errs[i])
		}
		if firstOfferID == 0 {
			firstOfferID = offers[i].ID
		} else if offers[i].ID != firstOfferID {
			t.Fatalf("parallel dispatch created distinct offer %d vs %d", offers[i].ID, firstOfferID)
		}
	}

	state, err := service.GetOrderDispatch(ctx, order.ID)
	if err != nil {
		t.Fatalf("get order dispatch: %v", err)
	}
	if len(state.Offers) != 1 {
		t.Fatalf("offer count = %d, want exactly 1", len(state.Offers))
	}

	// Race AcceptOffer across 20 goroutines for the same offer and across riders.
	var acceptWins atomic.Int32
	startAccept := make(chan struct{})
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startAccept
			targetRider := state.Offers[0].RiderID
			if idx%2 == 1 {
				targetRider = 2
			}
			if _, err := service.AcceptOffer(ctx, firstOfferID, targetRider); err == nil {
				acceptWins.Add(1)
			}
		}(i)
	}
	close(startAccept)
	wg.Wait()

	if acceptWins.Load() != 1 {
		t.Fatalf("accept wins = %d, want exactly 1", acceptWins.Load())
	}
}

func TestParallelDispatchRespectsRiderCapacity(t *testing.T) {
	service, orderRepo, dispatchStore, locationStore, _, _ := newTestHarness(t, 5.0, 30*time.Second)
	ctx := context.Background()

	lat, lng := 12.9716, 77.5946
	// Rider 1 (closest) has capacity 2; Rider 2 has capacity 1. Total fleet capacity = 3.
	dispatchStore.SetRiderCapacity(1, 2)
	dispatchStore.SetRiderCapacity(2, 1)
	if err := locationStore.Ping(ctx, 1, riders.Point{Lat: lat + 0.0005, Lng: lng}); err != nil {
		t.Fatalf("ping rider 1: %v", err)
	}
	if err := locationStore.Ping(ctx, 2, riders.Point{Lat: lat + 0.0020, Lng: lng}); err != nil {
		t.Fatalf("ping rider 2: %v", err)
	}

	const orderCount = 6
	createdOrders := make([]orders.Order, orderCount)
	for i := 0; i < orderCount; i++ {
		order, err := orderRepo.Create(ctx, orders.Order{
			Customer:  fmt.Sprintf("Customer-%d", i),
			Status:    orders.StatusReady,
			PickupLat: &lat,
			PickupLng: &lng,
		})
		if err != nil {
			t.Fatalf("create order %d: %v", i, err)
		}
		createdOrders[i] = order
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	offered := make([]Offer, orderCount)
	offerErrs := make([]error, orderCount)

	for i := 0; i < orderCount; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			offered[idx], offerErrs[idx] = service.DispatchOrder(ctx, createdOrders[idx].ID)
		}(i)
	}
	close(start)
	wg.Wait()

	rider1Offers := 0
	rider2Offers := 0
	noRiderCount := 0
	for i := 0; i < orderCount; i++ {
		if errors.Is(offerErrs[i], ErrNoAvailableRiders) {
			noRiderCount++
			continue
		}
		if offerErrs[i] != nil {
			t.Fatalf("order %d unexpected dispatch err = %v", i, offerErrs[i])
		}
		switch offered[i].RiderID {
		case 1:
			rider1Offers++
			if _, err := service.AcceptOffer(ctx, offered[i].ID, 1); err != nil {
				t.Fatalf("rider 1 accept offer %d: %v", offered[i].ID, err)
			}
		case 2:
			rider2Offers++
			if _, err := service.AcceptOffer(ctx, offered[i].ID, 2); err != nil {
				t.Fatalf("rider 2 accept offer %d: %v", offered[i].ID, err)
			}
		default:
			t.Fatalf("unexpected rider id %d", offered[i].RiderID)
		}
	}

	if rider1Offers != 2 || rider2Offers != 1 || noRiderCount != 3 {
		t.Fatalf("counts rider1=%d rider2=%d noRider=%d, want 2/1/3", rider1Offers, rider2Offers, noRiderCount)
	}
	if active1 := orderRepo.CountActiveByRider(1); active1 != 2 {
		t.Fatalf("rider 1 active orders = %d, want 2", active1)
	}
	if active2 := orderRepo.CountActiveByRider(2); active2 != 1 {
		t.Fatalf("rider 2 active orders = %d, want 1", active2)
	}

	// Completing one of rider 1's orders frees capacity for one waiting READY order.
	var rider1Order orders.Order
	for _, order := range orderRepo.All() {
		if order.RiderID != nil && *order.RiderID == 1 {
			rider1Order = order
			break
		}
	}
	rider1Order.Status = orders.StatusPickedUp
	if _, err := orderRepo.Update(ctx, rider1Order, orders.StatusReady); err != nil {
		t.Fatalf("pickup order: %v", err)
	}
	rider1Order.Status = orders.StatusDelivered
	if _, err := orderRepo.Update(ctx, rider1Order, orders.StatusPickedUp); err != nil {
		t.Fatalf("deliver order: %v", err)
	}

	if err := service.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending after delivery: %v", err)
	}
	pendingFor1, err := service.ListRiderOffers(ctx, 1, ptrOfferStatus(OfferPending))
	if err != nil {
		t.Fatalf("list rider 1 pending offers: %v", err)
	}
	if len(pendingFor1) != 1 {
		t.Fatalf("rider 1 pending offers after freeing capacity = %d, want 1", len(pendingFor1))
	}
}

func TestAcceptOfferEnforcesCapacityUnderDirectConcurrentAccepts(t *testing.T) {
	service, orderRepo, dispatchStore, _, now, _ := newTestHarness(t, 5.0, 30*time.Second)
	ctx := context.Background()

	dispatchStore.SetRiderCapacity(7, 1)
	lat, lng := 12.9716, 77.5946
	orderA, err := orderRepo.Create(ctx, orders.Order{Customer: "A", Status: orders.StatusReady, PickupLat: &lat, PickupLng: &lng})
	if err != nil {
		t.Fatalf("create order A: %v", err)
	}
	orderB, err := orderRepo.Create(ctx, orders.Order{Customer: "B", Status: orders.StatusReady, PickupLat: &lat, PickupLng: &lng})
	if err != nil {
		t.Fatalf("create order B: %v", err)
	}

	// Simulate two pre-existing pending offers on rider 7 (e.g. capacity was reduced from 2 to 1).
	dispatchStore.SetRiderCapacity(7, 2)
	offerA, err := dispatchStore.TryCreateOffer(ctx, orderA.ID, *now, 30*time.Second, []riders.NearbyRider{{ID: 7, Distance: 0.1}})
	if err != nil {
		t.Fatalf("create offer A: %v", err)
	}
	offerB, err := dispatchStore.TryCreateOffer(ctx, orderB.ID, *now, 30*time.Second, []riders.NearbyRider{{ID: 7, Distance: 0.1}})
	if err != nil {
		t.Fatalf("create offer B: %v", err)
	}
	dispatchStore.SetRiderCapacity(7, 1)

	var wins atomic.Int32
	var capErrors atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, offerID := range []int64{offerA.ID, offerB.ID} {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			<-start
			_, acceptErr := service.AcceptOffer(ctx, id, 7)
			if acceptErr == nil {
				wins.Add(1)
			} else if errors.Is(acceptErr, ErrRiderCapacityExceeded) {
				capErrors.Add(1)
			}
		}(offerID)
	}
	close(start)
	wg.Wait()

	if wins.Load() != 1 || capErrors.Load() != 1 {
		t.Fatalf("wins=%d capErrors=%d, want 1/1", wins.Load(), capErrors.Load())
	}
}

func ptrOfferStatus(s OfferStatus) *OfferStatus {
	return &s
}
