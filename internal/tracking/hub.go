package tracking

import (
	"math"
	"sync"

	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
)

const (
	RiderSpeedKmH     = 20.0
	earthRadiusKm     = 6371.0
	defaultBufferSize = 16
)

type Location struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

type Event struct {
	Type     string        `json:"-"`
	OrderID  string        `json:"order_id"`
	Status   orders.Status `json:"status"`
	RiderID  *int64        `json:"rider_id,omitempty"`
	Location *Location     `json:"location"`
	ETA      *int          `json:"eta"`
	ETAType  *string       `json:"eta_type,omitempty"`
}

// Hub is an in-process pub/sub registry for order tracking SSE streams.
// Note: it is scoped to a single API instance; horizontal scaling requires an
// external broker such as Redis Pub/Sub.
type Hub struct {
	mu          sync.RWMutex
	subscribers map[string]map[uint64]chan Event
	nextID      uint64
	bufferSize  int
}

func NewHub() *Hub {
	return &Hub{
		subscribers: make(map[string]map[uint64]chan Event),
		bufferSize:  defaultBufferSize,
	}
}

func (hub *Hub) Subscribe(orderID string) (<-chan Event, func()) {
	hub.mu.Lock()
	defer hub.mu.Unlock()

	hub.nextID++
	subID := hub.nextID
	ch := make(chan Event, hub.bufferSize)
	orderSubs, ok := hub.subscribers[orderID]
	if !ok {
		orderSubs = make(map[uint64]chan Event)
		hub.subscribers[orderID] = orderSubs
	}
	orderSubs[subID] = ch

	var once sync.Once
	unsubscribe := func() {
		once.Do(func() {
			hub.mu.Lock()
			defer hub.mu.Unlock()

			if subs, exists := hub.subscribers[orderID]; exists {
				if subCh, found := subs[subID]; found {
					delete(subs, subID)
					close(subCh)
				}
				if len(subs) == 0 {
					delete(hub.subscribers, orderID)
				}
			}
		})
	}
	return ch, unsubscribe
}

// Publish delivers an event to all current subscribers of orderID without
// blocking on slow consumers.
func (hub *Hub) Publish(orderID string, event Event) {
	hub.mu.RLock()
	subs := hub.subscribers[orderID]
	channels := make([]chan Event, 0, len(subs))
	for _, ch := range subs {
		channels = append(channels, ch)
	}
	hub.mu.RUnlock()

	for _, ch := range channels {
		select {
		case ch <- event:
		default:
			// Drop for slow client so other subscribers are never blocked.
		}
	}
}

func (hub *Hub) SubscriberCount(orderID string) int {
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return len(hub.subscribers[orderID])
}

func (hub *Hub) HasSubscribers() bool {
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return len(hub.subscribers) > 0
}

// HaversineKm returns straight-line great-circle distance in kilometers.
func HaversineKm(a, b riders.Point) float64 {
	lat1 := a.Lat * math.Pi / 180.0
	lat2 := b.Lat * math.Pi / 180.0
	dLat := (b.Lat - a.Lat) * math.Pi / 180.0
	dLng := (b.Lng - a.Lng) * math.Pi / 180.0

	sinHalfLat := math.Sin(dLat / 2.0)
	sinHalfLng := math.Sin(dLng / 2.0)
	h := sinHalfLat*sinHalfLat + math.Cos(lat1)*math.Cos(lat2)*sinHalfLng*sinHalfLng
	return 2.0 * earthRadiusKm * math.Asin(math.Min(1.0, math.Sqrt(h)))
}

// ComputeETA returns straight-line ETA in seconds at 20 km/h and its type
// ("delivery" or "pickup"). Returns nil when rider location is unavailable,
// the order is terminal, or required coordinates are missing.
func ComputeETA(status orders.Status, riderLoc, restaurantLoc, deliveryLoc *riders.Point) (*int, *string) {
	if riderLoc == nil || status == orders.StatusDelivered || status == orders.StatusCancelled {
		return nil, nil
	}

	switch status {
	case orders.StatusPlaced, orders.StatusAccepted, orders.StatusReady:
		if restaurantLoc == nil {
			return nil, nil
		}
		distKm := HaversineKm(*riderLoc, *restaurantLoc)
		etaType := "pickup"
		if deliveryLoc != nil {
			distKm += HaversineKm(*restaurantLoc, *deliveryLoc)
			etaType = "delivery"
		}
		seconds := int(math.Round((distKm / RiderSpeedKmH) * 3600.0))
		return &seconds, &etaType

	case orders.StatusPickedUp:
		if deliveryLoc == nil {
			return nil, nil
		}
		distKm := HaversineKm(*riderLoc, *deliveryLoc)
		etaType := "delivery"
		seconds := int(math.Round((distKm / RiderSpeedKmH) * 3600.0))
		return &seconds, &etaType

	default:
		return nil, nil
	}
}
