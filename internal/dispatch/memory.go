package dispatch

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
)

const defaultInMemoryRiderCapacity = 2

type InMemoryStore struct {
	mu                  sync.Mutex
	orders              *orders.InMemoryRepository
	restaurantLocations map[int64]riders.Point
	riderCapacities     map[int64]int
	orderRounds         map[string]int
	offers              map[int64]Offer
	nextOfferID         int64
}

func NewInMemoryStore(orderRepo *orders.InMemoryRepository) *InMemoryStore {
	if orderRepo == nil {
		panic("orders repository is required")
	}
	return &InMemoryStore{
		orders:              orderRepo,
		restaurantLocations: make(map[int64]riders.Point),
		riderCapacities:     make(map[int64]int),
		orderRounds:         make(map[string]int),
		offers:              make(map[int64]Offer),
	}
}

func (store *InMemoryStore) SetRiderCapacity(riderID int64, capacity int) {
	if capacity < 1 {
		return
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	store.riderCapacities[riderID] = capacity
}

func (store *InMemoryStore) SetRestaurantLocation(_ context.Context, restaurantID int64, point riders.Point) error {
	if err := ValidatePoint(point); err != nil {
		return err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	store.restaurantLocations[restaurantID] = point
	return nil
}

func (store *InMemoryStore) GetRestaurantLocation(_ context.Context, restaurantID int64) (riders.Point, bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	point, ok := store.restaurantLocations[restaurantID]
	return point, ok, nil
}

func (store *InMemoryStore) GetPickupTarget(ctx context.Context, orderID string) (PickupTarget, error) {
	order, err := store.orders.Get(ctx, orderID)
	if err != nil {
		return PickupTarget{}, err
	}
	target := PickupTarget{
		OrderID:      order.ID,
		Status:       order.Status,
		RiderID:      order.RiderID,
		RestaurantID: order.RestaurantID,
	}
	if order.PickupLat != nil && order.PickupLng != nil {
		target.Point = riders.Point{Lat: *order.PickupLat, Lng: *order.PickupLng}
		target.HasPoint = true
		return target, nil
	}
	if order.RestaurantID != nil {
		store.mu.Lock()
		point, ok := store.restaurantLocations[*order.RestaurantID]
		store.mu.Unlock()
		if ok {
			target.Point = point
			target.HasPoint = true
		}
	}
	return target, nil
}

func (store *InMemoryStore) ResetDispatchRound(ctx context.Context, orderID string) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	order, err := store.orders.Get(ctx, orderID)
	if err != nil {
		return err
	}
	if order.RiderID != nil {
		return ErrOrderAlreadyAssigned
	}
	if order.Status != orders.StatusReady {
		return ErrOrderNotReady
	}
	for _, offer := range store.offers {
		if offer.OrderID == orderID && offer.Status == OfferPending {
			return nil
		}
	}
	store.orderRounds[orderID] = store.roundLocked(orderID) + 1
	return nil
}

func (store *InMemoryStore) TryCreateOffer(
	ctx context.Context,
	orderID string,
	now time.Time,
	ttl time.Duration,
	candidates []riders.NearbyRider,
) (Offer, error) {
	now = effectiveTime(now)

	store.mu.Lock()
	defer store.mu.Unlock()

	order, err := store.orders.Get(ctx, orderID)
	if err != nil {
		return Offer{}, err
	}
	if order.RiderID != nil {
		return Offer{}, ErrOrderAlreadyAssigned
	}
	if order.Status != orders.StatusReady {
		return Offer{}, ErrOrderNotReady
	}

	// Expire any stale pending offer on this order, or return an active one idempotently.
	for id, offer := range store.offers {
		if offer.OrderID != orderID || offer.Status != OfferPending {
			continue
		}
		if now.Before(offer.ExpiresAt) {
			return cloneOffer(offer), nil
		}
		responded := now
		offer.Status = OfferExpired
		offer.RespondedAt = &responded
		store.offers[id] = offer
	}

	round := store.roundLocked(orderID)
	tried := make(map[int64]struct{})
	for _, offer := range store.offers {
		if offer.OrderID == orderID && offer.Round == round {
			tried[offer.RiderID] = struct{}{}
		}
	}

	for _, candidate := range candidates {
		if _, alreadyTried := tried[candidate.ID]; alreadyTried {
			continue
		}
		capacity := store.riderCapacityLocked(candidate.ID)
		activeOrders := store.orders.CountActiveByRider(candidate.ID)
		pendingOffers := store.countPendingOffersLocked(candidate.ID, now)
		if activeOrders+pendingOffers >= capacity {
			continue
		}

		store.nextOfferID++
		created := Offer{
			ID:         store.nextOfferID,
			OrderID:    orderID,
			Round:      round,
			RiderID:    candidate.ID,
			Status:     OfferPending,
			DistanceKm: candidate.Distance,
			OfferedAt:  now,
			ExpiresAt:  now.Add(ttl),
		}
		store.offers[created.ID] = created
		return cloneOffer(created), nil
	}

	return Offer{}, ErrNoAvailableRiders
}

func (store *InMemoryStore) AcceptOffer(ctx context.Context, offerID int64, riderID int64, now time.Time) (AcceptResult, error) {
	now = effectiveTime(now)

	store.mu.Lock()
	defer store.mu.Unlock()

	offer, ok := store.offers[offerID]
	if !ok {
		return AcceptResult{}, ErrOfferNotFound
	}
	if offer.RiderID != riderID {
		return AcceptResult{}, ErrForbiddenOffer
	}
	if offer.Status != OfferPending {
		if offer.Status == OfferExpired {
			return AcceptResult{Offer: cloneOffer(offer)}, ErrOfferExpired
		}
		return AcceptResult{}, ErrOfferNotPending
	}
	if !now.Before(offer.ExpiresAt) {
		responded := now
		offer.Status = OfferExpired
		offer.RespondedAt = &responded
		store.offers[offerID] = offer
		return AcceptResult{Offer: cloneOffer(offer)}, ErrOfferExpired
	}

	order, err := store.orders.Get(ctx, offer.OrderID)
	if err != nil {
		return AcceptResult{}, err
	}
	if order.RiderID != nil {
		return AcceptResult{}, ErrOrderAlreadyAssigned
	}
	if order.Status != orders.StatusReady {
		return AcceptResult{}, ErrOrderNotReady
	}

	capacity := store.riderCapacityLocked(riderID)
	if store.orders.CountActiveByRider(riderID) >= capacity {
		return AcceptResult{}, ErrRiderCapacityExceeded
	}

	assignedOrder, err := store.orders.AssignRider(ctx, offer.OrderID, riderID)
	if err != nil {
		return AcceptResult{}, ErrOrderAlreadyAssigned
	}

	responded := now
	offer.Status = OfferAccepted
	offer.RespondedAt = &responded
	store.offers[offerID] = offer

	return AcceptResult{
		Order: assignedOrder,
		Offer: cloneOffer(offer),
	}, nil
}

func (store *InMemoryStore) DeclineOffer(ctx context.Context, offerID int64, riderID int64, now time.Time) (Offer, error) {
	now = effectiveTime(now)

	store.mu.Lock()
	defer store.mu.Unlock()

	offer, ok := store.offers[offerID]
	if !ok {
		return Offer{}, ErrOfferNotFound
	}
	if offer.RiderID != riderID {
		return Offer{}, ErrForbiddenOffer
	}
	if offer.Status != OfferPending {
		if offer.Status == OfferExpired {
			return cloneOffer(offer), ErrOfferExpired
		}
		return Offer{}, ErrOfferNotPending
	}

	responded := now
	offer.RespondedAt = &responded
	if !now.Before(offer.ExpiresAt) {
		offer.Status = OfferExpired
		store.offers[offerID] = offer
		return cloneOffer(offer), ErrOfferExpired
	}

	offer.Status = OfferDeclined
	store.offers[offerID] = offer
	return cloneOffer(offer), nil
}

func (store *InMemoryStore) ExpireAndListReadyOrderIDs(_ context.Context, now time.Time, limit int) ([]string, error) {
	now = effectiveTime(now)
	if limit <= 0 {
		limit = 100
	}

	store.mu.Lock()
	defer store.mu.Unlock()

	seen := make(map[string]struct{})
	orderIDs := make([]string, 0)

	// Expire any pending offers whose deadline has passed.
	expiredIDs := make([]int64, 0)
	for id, offer := range store.offers {
		if offer.Status == OfferPending && !now.Before(offer.ExpiresAt) {
			expiredIDs = append(expiredIDs, id)
		}
	}
	sort.Slice(expiredIDs, func(i, j int) bool {
		return store.offers[expiredIDs[i]].ExpiresAt.Before(store.offers[expiredIDs[j]].ExpiresAt)
	})
	for _, id := range expiredIDs {
		offer := store.offers[id]
		responded := now
		offer.Status = OfferExpired
		offer.RespondedAt = &responded
		store.offers[id] = offer
		if _, exists := seen[offer.OrderID]; !exists {
			seen[offer.OrderID] = struct{}{}
			orderIDs = append(orderIDs, offer.OrderID)
			if len(orderIDs) >= limit {
				return orderIDs, nil
			}
		}
	}

	// Include READY unassigned orders with pickup locations and no active pending offer.
	pendingOrders := make(map[string]struct{})
	for _, offer := range store.offers {
		if offer.Status == OfferPending {
			pendingOrders[offer.OrderID] = struct{}{}
		}
	}
	for _, order := range store.orders.All() {
		if order.Status != orders.StatusReady || order.RiderID != nil {
			continue
		}
		if _, hasPending := pendingOrders[order.ID]; hasPending {
			continue
		}
		hasLocation := order.PickupLat != nil && order.PickupLng != nil
		if !hasLocation && order.RestaurantID != nil {
			_, hasLocation = store.restaurantLocations[*order.RestaurantID]
		}
		if !hasLocation {
			continue
		}
		if _, exists := seen[order.ID]; !exists {
			seen[order.ID] = struct{}{}
			orderIDs = append(orderIDs, order.ID)
			if len(orderIDs) >= limit {
				return orderIDs, nil
			}
		}
	}

	return orderIDs, nil
}

func (store *InMemoryStore) ListRiderOffers(_ context.Context, riderID int64, status *OfferStatus, now time.Time) ([]Offer, error) {
	now = effectiveTime(now)

	store.mu.Lock()
	defer store.mu.Unlock()

	result := make([]Offer, 0)
	for _, offer := range store.offers {
		if offer.RiderID != riderID {
			continue
		}
		if status != nil {
			if offer.Status != *status {
				continue
			}
			if *status == OfferPending && !now.Before(offer.ExpiresAt) {
				continue
			}
		}
		result = append(result, cloneOffer(offer))
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID > result[j].ID
	})
	return result, nil
}

func (store *InMemoryStore) GetOrderDispatch(ctx context.Context, orderID string) (OrderDispatchState, error) {
	order, err := store.orders.Get(ctx, orderID)
	if err != nil {
		return OrderDispatchState{}, err
	}

	store.mu.Lock()
	defer store.mu.Unlock()

	orderOffers := make([]Offer, 0)
	for _, offer := range store.offers {
		if offer.OrderID == orderID {
			orderOffers = append(orderOffers, cloneOffer(offer))
		}
	}
	sort.Slice(orderOffers, func(i, j int) bool {
		return orderOffers[i].ID < orderOffers[j].ID
	})
	return OrderDispatchState{
		Order:  order,
		Offers: orderOffers,
	}, nil
}

func (store *InMemoryStore) roundLocked(orderID string) int {
	if round, ok := store.orderRounds[orderID]; ok && round >= 1 {
		return round
	}
	return 1
}

func (store *InMemoryStore) riderCapacityLocked(riderID int64) int {
	if capacity, ok := store.riderCapacities[riderID]; ok && capacity > 0 {
		return capacity
	}
	return defaultInMemoryRiderCapacity
}

func (store *InMemoryStore) countPendingOffersLocked(riderID int64, now time.Time) int {
	count := 0
	for _, offer := range store.offers {
		if offer.RiderID == riderID && offer.Status == OfferPending && now.Before(offer.ExpiresAt) {
			count++
		}
	}
	return count
}

func effectiveTime(now time.Time) time.Time {
	if now.IsZero() {
		return time.Now().UTC()
	}
	return now.UTC()
}

func cloneOffer(offer Offer) Offer {
	if offer.RespondedAt != nil {
		t := *offer.RespondedAt
		offer.RespondedAt = &t
	}
	return offer
}
