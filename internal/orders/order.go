package orders

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Status string

const (
	StatusPlaced    Status = "PLACED"
	StatusAccepted  Status = "ACCEPTED"
	StatusReady     Status = "READY"
	StatusPickedUp  Status = "PICKED_UP"
	StatusDelivered Status = "DELIVERED"
	StatusCancelled Status = "CANCELLED"
)

var (
	ErrUnknownStatus         = errors.New("unknown order status")
	ErrInvalidTransition     = errors.New("invalid order status transition")
	ErrInvalidOrder          = errors.New("invalid order")
	ErrNotFound              = errors.New("order not found")
	ErrInvalidPagination     = errors.New("invalid order pagination")
	ErrOrderConflict         = errors.New("order changed concurrently")
	ErrInvalidIdempotencyKey = errors.New("invalid idempotency key")
	ErrIdempotencyConflict   = errors.New("idempotency key reused with different order data")
	ErrPaymentRequired       = errors.New("order must be paid before it can be accepted")
	ErrPaymentAmountMismatch = errors.New("payment amount does not match order total")
	ErrInvalidPaymentEvent   = errors.New("invalid payment event")
)

const MaxPageSize = 100

type Order struct {
	ID           string     `json:"id"`
	Customer     string     `json:"customer,omitempty"`
	CustomerName string     `json:"customer_name,omitempty"`
	Status       Status     `json:"status"`
	CustomerID   *int64     `json:"customer_id,omitempty"`
	RestaurantID *int64     `json:"restaurant_id,omitempty"`
	RiderID      *int64     `json:"rider_id,omitempty"`
	PickupLat    *float64   `json:"pickup_lat,omitempty"`
	PickupLng    *float64   `json:"pickup_lng,omitempty"`
	DeliveryLat  *float64   `json:"delivery_lat,omitempty"`
	DeliveryLng  *float64   `json:"delivery_lng,omitempty"`
	Total        int        `json:"total"`
	PaidAt       *time.Time `json:"paid_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at,omitempty"`
	UpdatedAt    time.Time  `json:"updated_at,omitempty"`
}

type ActiveOrderLister interface {
	ActiveOrdersByRider(ctx context.Context, riderID int64) ([]Order, error)
}

type ActiveOrdersQuery interface {
	ListActiveOrders(ctx context.Context, limit int) ([]Order, error)
}

type OrderScope struct {
	CustomerID   *int64
	RestaurantID *int64
	RiderID      *int64
}

type ScopedLister interface {
	ListScoped(ctx context.Context, afterID int64, limit int, scope OrderScope) ([]Order, error)
}

type PaymentEvent struct {
	ID        string
	EventType string
	OrderID   string
	Amount    int
}

type PaymentResult struct {
	Order    Order `json:"order"`
	Replayed bool  `json:"replayed"`
}

type PaymentProcessor interface {
	ProcessPaymentWebhook(ctx context.Context, event PaymentEvent) (PaymentResult, error)
}

func (order Order) Validate() error {
	if strings.TrimSpace(order.ID) == "" {
		return fmt.Errorf("%w: id is required", ErrInvalidOrder)
	}
	if strings.TrimSpace(order.Customer) == "" && strings.TrimSpace(order.CustomerName) == "" {
		return fmt.Errorf("%w: customer is required", ErrInvalidOrder)
	}
	if !order.Status.isKnown() {
		return fmt.Errorf("%w: %q", ErrUnknownStatus, order.Status)
	}
	if order.CustomerID != nil && *order.CustomerID < 1 {
		return fmt.Errorf("%w: customer_id must be positive", ErrInvalidOrder)
	}
	if order.RestaurantID != nil && *order.RestaurantID < 1 {
		return fmt.Errorf("%w: restaurant_id must be positive", ErrInvalidOrder)
	}
	if order.RiderID != nil && *order.RiderID < 1 {
		return fmt.Errorf("%w: rider_id must be positive", ErrInvalidOrder)
	}
	if order.Total < 0 {
		return fmt.Errorf("%w: total must be non-negative", ErrInvalidOrder)
	}
	if (order.PickupLat == nil) != (order.PickupLng == nil) {
		return fmt.Errorf("%w: pickup_lat and pickup_lng must be provided together", ErrInvalidOrder)
	}
	if order.PickupLat != nil {
		lat := *order.PickupLat
		lng := *order.PickupLng
		if math.IsNaN(lat) || math.IsInf(lat, 0) || lat < -90 || lat > 90 {
			return fmt.Errorf("%w: pickup_lat out of range", ErrInvalidOrder)
		}
		if math.IsNaN(lng) || math.IsInf(lng, 0) || lng < -180 || lng > 180 {
			return fmt.Errorf("%w: pickup_lng out of range", ErrInvalidOrder)
		}
	}
	if (order.DeliveryLat == nil) != (order.DeliveryLng == nil) {
		return fmt.Errorf("%w: delivery_lat and delivery_lng must be provided together", ErrInvalidOrder)
	}
	if order.DeliveryLat != nil {
		lat := *order.DeliveryLat
		lng := *order.DeliveryLng
		if math.IsNaN(lat) || math.IsInf(lat, 0) || lat < -90 || lat > 90 {
			return fmt.Errorf("%w: delivery_lat out of range", ErrInvalidOrder)
		}
		if math.IsNaN(lng) || math.IsInf(lng, 0) || lng < -180 || lng > 180 {
			return fmt.Errorf("%w: delivery_lng out of range", ErrInvalidOrder)
		}
	}
	return nil
}

type Repository interface {
	Create(ctx context.Context, order Order) (Order, error)
	CreateIdempotent(ctx context.Context, key string, order Order) (Order, bool, error)
	Get(ctx context.Context, id string) (Order, error)
	List(ctx context.Context, afterID int64, limit int) ([]Order, error)
	Update(ctx context.Context, order Order, expectedStatus Status) (Order, error)
	Delete(ctx context.Context, id string) error
}

type idempotencyRecord struct {
	customer     string
	status       Status
	customerID   *int64
	restaurantID *int64
	pickupLat    *float64
	pickupLng    *float64
	deliveryLat  *float64
	deliveryLng  *float64
	total        int
	order        Order
}

type processedPaymentEvent struct {
	orderID   string
	eventType string
	amount    int
}

type InMemoryRepository struct {
	mu             sync.RWMutex
	orders         map[string]Order
	idempotencyMap map[string]idempotencyRecord
	paymentEvents  map[string]processedPaymentEvent
	nextID         uint64
}

func NewInMemoryRepository() *InMemoryRepository {
	return &InMemoryRepository{
		orders:         make(map[string]Order),
		idempotencyMap: make(map[string]idempotencyRecord),
		paymentEvents:  make(map[string]processedPaymentEvent),
	}
}

func (repository *InMemoryRepository) Create(_ context.Context, order Order) (Order, error) {
	repository.mu.Lock()
	defer repository.mu.Unlock()

	return repository.createLocked(order)
}

func (repository *InMemoryRepository) CreateIdempotent(_ context.Context, key string, order Order) (Order, bool, error) {
	key = strings.TrimSpace(key)
	if key == "" || len(key) > 200 {
		return Order{}, false, ErrInvalidIdempotencyKey
	}

	repository.mu.Lock()
	defer repository.mu.Unlock()

	if order.Status == "" {
		order.Status = StatusPlaced
	}
	customer := strings.TrimSpace(order.Customer)
	if customer == "" {
		customer = strings.TrimSpace(order.CustomerName)
	}

	scopedKey := key
	if order.CustomerID != nil {
		scopedKey = fmt.Sprintf("%d:%s", *order.CustomerID, key)
	}
	if existing, ok := repository.idempotencyMap[scopedKey]; ok {
		if existing.customer != customer ||
			existing.status != order.Status ||
			existing.total != order.Total ||
			!equalInt64Ptr(existing.customerID, order.CustomerID) ||
			!equalInt64Ptr(existing.restaurantID, order.RestaurantID) ||
			!equalFloat64Ptr(existing.pickupLat, order.PickupLat) ||
			!equalFloat64Ptr(existing.pickupLng, order.PickupLng) ||
			!equalFloat64Ptr(existing.deliveryLat, order.DeliveryLat) ||
			!equalFloat64Ptr(existing.deliveryLng, order.DeliveryLng) {
			return Order{}, false, ErrIdempotencyConflict
		}
		return cloneOrder(existing.order), true, nil
	}

	created, err := repository.createLocked(order)
	if err != nil {
		return Order{}, false, err
	}
	repository.idempotencyMap[scopedKey] = idempotencyRecord{
		customer:     customer,
		status:       created.Status,
		customerID:   cloneInt64Ptr(created.CustomerID),
		restaurantID: cloneInt64Ptr(created.RestaurantID),
		pickupLat:    cloneFloat64Ptr(created.PickupLat),
		pickupLng:    cloneFloat64Ptr(created.PickupLng),
		deliveryLat:  cloneFloat64Ptr(created.DeliveryLat),
		deliveryLng:  cloneFloat64Ptr(created.DeliveryLng),
		total:        created.Total,
		order:        cloneOrder(created),
	}
	return cloneOrder(created), false, nil
}

func (repository *InMemoryRepository) createLocked(order Order) (Order, error) {
	if order.Status == "" {
		order.Status = StatusPlaced
	}
	order.ID = fmt.Sprintf("%d", repository.nextID+1)
	if err := order.Validate(); err != nil {
		return Order{}, err
	}
	stored := cloneOrder(order)
	now := time.Now().UTC()
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = now
	}
	stored.UpdatedAt = now
	repository.nextID++
	repository.orders[stored.ID] = stored
	return cloneOrder(stored), nil
}

func (repository *InMemoryRepository) Get(_ context.Context, id string) (Order, error) {
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	order, ok := repository.orders[id]
	if !ok {
		return Order{}, ErrNotFound
	}
	return cloneOrder(order), nil
}

func (repository *InMemoryRepository) List(_ context.Context, afterID int64, limit int) ([]Order, error) {
	if afterID < 0 || limit < 1 || limit > MaxPageSize {
		return nil, ErrInvalidPagination
	}
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	result := make([]Order, 0, len(repository.orders))
	for _, order := range repository.orders {
		id, err := strconv.ParseInt(order.ID, 10, 64)
		if err == nil && id > afterID {
			result = append(result, cloneOrder(order))
		}
	}
	sort.Slice(result, func(i, j int) bool {
		left, leftErr := strconv.ParseUint(result[i].ID, 10, 64)
		right, rightErr := strconv.ParseUint(result[j].ID, 10, 64)
		if leftErr == nil && rightErr == nil {
			return left < right
		}
		return result[i].ID < result[j].ID
	})
	if len(result) > limit+1 {
		result = result[:limit+1]
	}
	return result, nil
}

// ListScoped returns paginated orders matching the provided ownership scope.
func (repository *InMemoryRepository) ListScoped(_ context.Context, afterID int64, limit int, scope OrderScope) ([]Order, error) {
	if afterID < 0 || limit < 1 || limit > MaxPageSize {
		return nil, ErrInvalidPagination
	}
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	result := make([]Order, 0, len(repository.orders))
	for _, order := range repository.orders {
		if scope.CustomerID != nil && (order.CustomerID == nil || *order.CustomerID != *scope.CustomerID) {
			continue
		}
		if scope.RestaurantID != nil && (order.RestaurantID == nil || *order.RestaurantID != *scope.RestaurantID) {
			continue
		}
		if scope.RiderID != nil && (order.RiderID == nil || *order.RiderID != *scope.RiderID) {
			continue
		}
		id, err := strconv.ParseInt(order.ID, 10, 64)
		if err == nil && id > afterID {
			result = append(result, cloneOrder(order))
		}
	}
	sort.Slice(result, func(i, j int) bool {
		left, leftErr := strconv.ParseUint(result[i].ID, 10, 64)
		right, rightErr := strconv.ParseUint(result[j].ID, 10, 64)
		if leftErr == nil && rightErr == nil {
			return left < right
		}
		return result[i].ID < result[j].ID
	})
	if len(result) > limit+1 {
		result = result[:limit+1]
	}
	return result, nil
}

func (repository *InMemoryRepository) Update(_ context.Context, order Order, expectedStatus Status) (Order, error) {
	if err := order.Validate(); err != nil {
		return Order{}, err
	}

	repository.mu.Lock()
	defer repository.mu.Unlock()

	current, ok := repository.orders[order.ID]
	if !ok {
		return Order{}, ErrNotFound
	}
	if current.Status != expectedStatus {
		return Order{}, ErrOrderConflict
	}
	if order.Status == StatusAccepted && expectedStatus == StatusPlaced && current.PaidAt == nil {
		return Order{}, ErrPaymentRequired
	}
	stored := cloneOrder(order)
	if stored.Status == StatusCancelled {
		stored.RiderID = nil
	} else if stored.RiderID == nil && current.RiderID != nil {
		// Preserve an already assigned rider unless explicitly set.
		stored.RiderID = cloneInt64Ptr(current.RiderID)
	}
	// Preserve immutable delivery coordinates once created.
	stored.DeliveryLat = cloneFloat64Ptr(current.DeliveryLat)
	stored.DeliveryLng = cloneFloat64Ptr(current.DeliveryLng)
	// Preserve paid_at once set.
	if stored.PaidAt == nil && current.PaidAt != nil {
		stored.PaidAt = cloneTimePtr(current.PaidAt)
	}
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = current.CreatedAt
	}
	stored.UpdatedAt = time.Now().UTC()
	repository.orders[order.ID] = stored
	return cloneOrder(stored), nil
}

// ProcessPaymentWebhook atomically records a payment event and sets paid_at on the order.
func (repository *InMemoryRepository) ProcessPaymentWebhook(_ context.Context, event PaymentEvent) (PaymentResult, error) {
	event.ID = strings.TrimSpace(event.ID)
	event.EventType = strings.TrimSpace(event.EventType)
	event.OrderID = strings.TrimSpace(event.OrderID)
	if event.ID == "" || event.EventType == "" || event.OrderID == "" || event.Amount < 0 {
		return PaymentResult{}, ErrInvalidPaymentEvent
	}

	repository.mu.Lock()
	defer repository.mu.Unlock()

	if existing, seen := repository.paymentEvents[event.ID]; seen {
		result := PaymentResult{Replayed: true}
		if order, ok := repository.orders[existing.orderID]; ok {
			result.Order = cloneOrder(order)
		}
		return result, nil
	}

	order, ok := repository.orders[event.OrderID]
	if !ok {
		return PaymentResult{}, ErrNotFound
	}

	if order.Status == StatusCancelled {
		repository.paymentEvents[event.ID] = processedPaymentEvent{
			orderID:   event.OrderID,
			eventType: event.EventType,
			amount:    event.Amount,
		}
		return PaymentResult{Order: cloneOrder(order), Replayed: false}, nil
	}

	if event.Amount != order.Total {
		return PaymentResult{}, ErrPaymentAmountMismatch
	}

	if order.PaidAt == nil {
		now := time.Now().UTC()
		order.PaidAt = &now
		order.UpdatedAt = now
		repository.orders[order.ID] = order
	}
	repository.paymentEvents[event.ID] = processedPaymentEvent{
		orderID:   event.OrderID,
		eventType: event.EventType,
		amount:    event.Amount,
	}
	return PaymentResult{Order: cloneOrder(order), Replayed: false}, nil
}

func (repository *InMemoryRepository) Delete(_ context.Context, id string) error {
	repository.mu.Lock()
	defer repository.mu.Unlock()

	if _, ok := repository.orders[id]; !ok {
		return ErrNotFound
	}
	delete(repository.orders, id)
	return nil
}

// AssignRider atomically assigns a rider to an unassigned READY order.
func (repository *InMemoryRepository) AssignRider(_ context.Context, id string, riderID int64) (Order, error) {
	repository.mu.Lock()
	defer repository.mu.Unlock()

	current, ok := repository.orders[id]
	if !ok {
		return Order{}, ErrNotFound
	}
	if current.Status != StatusReady || current.RiderID != nil {
		return Order{}, ErrOrderConflict
	}
	assigned := riderID
	current.RiderID = &assigned
	current.UpdatedAt = time.Now().UTC()
	repository.orders[id] = current
	return cloneOrder(current), nil
}

// CountActiveByRider returns the number of active (READY or PICKED_UP) orders assigned to riderID.
func (repository *InMemoryRepository) CountActiveByRider(riderID int64) int {
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	count := 0
	for _, order := range repository.orders {
		if order.RiderID != nil && *order.RiderID == riderID &&
			(order.Status == StatusReady || order.Status == StatusPickedUp) {
			count++
		}
	}
	return count
}

// ActiveOrdersByRider returns active (READY or PICKED_UP) orders assigned to riderID.
func (repository *InMemoryRepository) ActiveOrdersByRider(_ context.Context, riderID int64) ([]Order, error) {
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	result := make([]Order, 0)
	for _, order := range repository.orders {
		if order.RiderID != nil && *order.RiderID == riderID &&
			(order.Status == StatusReady || order.Status == StatusPickedUp) {
			result = append(result, cloneOrder(order))
		}
	}
	sort.Slice(result, func(i, j int) bool {
		left, leftErr := strconv.ParseUint(result[i].ID, 10, 64)
		right, rightErr := strconv.ParseUint(result[j].ID, 10, 64)
		if leftErr == nil && rightErr == nil {
			return left < right
		}
		return result[i].ID < result[j].ID
	})
	return result, nil
}

// ListActiveOrders returns non-terminal orders (PLACED, ACCEPTED, READY, PICKED_UP).
func (repository *InMemoryRepository) ListActiveOrders(_ context.Context, limit int) ([]Order, error) {
	if limit <= 0 {
		limit = MaxPageSize
	}
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	result := make([]Order, 0)
	for _, order := range repository.orders {
		if order.Status == StatusDelivered || order.Status == StatusCancelled {
			continue
		}
		result = append(result, cloneOrder(order))
	}
	sort.Slice(result, func(i, j int) bool {
		left, leftErr := strconv.ParseUint(result[i].ID, 10, 64)
		right, rightErr := strconv.ParseUint(result[j].ID, 10, 64)
		if leftErr == nil && rightErr == nil {
			return left < right
		}
		return result[i].ID < result[j].ID
	})
	if len(result) > limit {
		result = result[:limit]
	}
	return result, nil
}

// All returns a snapshot of all orders sorted by numeric ID.
func (repository *InMemoryRepository) All() []Order {
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	result := make([]Order, 0, len(repository.orders))
	for _, order := range repository.orders {
		result = append(result, cloneOrder(order))
	}
	sort.Slice(result, func(i, j int) bool {
		left, leftErr := strconv.ParseUint(result[i].ID, 10, 64)
		right, rightErr := strconv.ParseUint(result[j].ID, 10, 64)
		if leftErr == nil && rightErr == nil {
			return left < right
		}
		return result[i].ID < result[j].ID
	})
	return result
}

func cloneOrder(order Order) Order {
	order.CustomerID = cloneInt64Ptr(order.CustomerID)
	order.RestaurantID = cloneInt64Ptr(order.RestaurantID)
	order.RiderID = cloneInt64Ptr(order.RiderID)
	order.PickupLat = cloneFloat64Ptr(order.PickupLat)
	order.PickupLng = cloneFloat64Ptr(order.PickupLng)
	order.DeliveryLat = cloneFloat64Ptr(order.DeliveryLat)
	order.DeliveryLng = cloneFloat64Ptr(order.DeliveryLng)
	order.PaidAt = cloneTimePtr(order.PaidAt)
	return order
}

func cloneTimePtr(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneInt64Ptr(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneFloat64Ptr(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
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

func (status Status) Transition(next Status) (Status, error) {
	if !status.isKnown() {
		return status, fmt.Errorf("%w: %q", ErrUnknownStatus, status)
	}
	if !next.isKnown() {
		return status, fmt.Errorf("%w: %q", ErrUnknownStatus, next)
	}

	allowed := false
	switch status {
	case StatusPlaced:
		allowed = next == StatusAccepted || next == StatusCancelled
	case StatusAccepted:
		allowed = next == StatusReady || next == StatusCancelled
	case StatusReady:
		allowed = next == StatusPickedUp || next == StatusCancelled
	case StatusPickedUp:
		allowed = next == StatusDelivered
	}
	if !allowed {
		return status, fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, status, next)
	}

	return next, nil
}

func (status Status) isKnown() bool {
	switch status {
	case StatusPlaced, StatusAccepted, StatusReady, StatusPickedUp, StatusDelivered, StatusCancelled:
		return true
	default:
		return false
	}
}
