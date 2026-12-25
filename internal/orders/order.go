package orders

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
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
)

const MaxPageSize = 100

type Order struct {
	ID           string `json:"id"`
	Customer     string `json:"customer,omitempty"`
	CustomerName string `json:"customer_name,omitempty"`
	Status       Status `json:"status"`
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
	customer string
	status   Status
	order    Order
}

type InMemoryRepository struct {
	mu             sync.RWMutex
	orders         map[string]Order
	idempotencyMap map[string]idempotencyRecord
	nextID         uint64
}

func NewInMemoryRepository() *InMemoryRepository {
	return &InMemoryRepository{
		orders:         make(map[string]Order),
		idempotencyMap: make(map[string]idempotencyRecord),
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

	if existing, ok := repository.idempotencyMap[key]; ok {
		if existing.customer != customer || existing.status != order.Status {
			return Order{}, false, ErrIdempotencyConflict
		}
		return existing.order, true, nil
	}

	created, err := repository.createLocked(order)
	if err != nil {
		return Order{}, false, err
	}
	repository.idempotencyMap[key] = idempotencyRecord{
		customer: customer,
		status:   created.Status,
		order:    created,
	}
	return created, false, nil
}

func (repository *InMemoryRepository) createLocked(order Order) (Order, error) {
	if order.Status == "" {
		order.Status = StatusPlaced
	}
	order.ID = fmt.Sprintf("%d", repository.nextID+1)
	if err := order.Validate(); err != nil {
		return Order{}, err
	}
	repository.nextID++
	repository.orders[order.ID] = order
	return order, nil
}

func (repository *InMemoryRepository) Get(_ context.Context, id string) (Order, error) {
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	order, ok := repository.orders[id]
	if !ok {
		return Order{}, ErrNotFound
	}
	return order, nil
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
			result = append(result, order)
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
	repository.orders[order.ID] = order
	return order, nil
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
		allowed = next == StatusReady
	case StatusReady:
		allowed = next == StatusPickedUp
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
