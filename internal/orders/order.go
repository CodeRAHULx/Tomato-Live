package orders

import (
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
	ErrUnknownStatus     = errors.New("unknown order status")
	ErrInvalidTransition = errors.New("invalid order status transition")
	ErrInvalidOrder      = errors.New("invalid order")
	ErrNotFound          = errors.New("order not found")
)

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
	Create(order Order) (Order, error)
	Get(id string) (Order, error)
	List() ([]Order, error)
	Update(order Order) (Order, error)
	Delete(id string) error
}

type InMemoryRepository struct {
	mu     sync.RWMutex
	orders map[string]Order
	nextID uint64
}

func NewInMemoryRepository() *InMemoryRepository {
	return &InMemoryRepository{
		orders: make(map[string]Order),
	}
}

func NewRepository() *InMemoryRepository {
	return NewInMemoryRepository()
}

func (repository *InMemoryRepository) Create(order Order) (Order, error) {
	repository.mu.Lock()
	defer repository.mu.Unlock()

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

func (repository *InMemoryRepository) Get(id string) (Order, error) {
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	order, ok := repository.orders[id]
	if !ok {
		return Order{}, ErrNotFound
	}
	return order, nil
}

func (repository *InMemoryRepository) List() ([]Order, error) {
	repository.mu.RLock()
	defer repository.mu.RUnlock()

	result := make([]Order, 0, len(repository.orders))
	for _, order := range repository.orders {
		result = append(result, order)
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

func (repository *InMemoryRepository) Update(order Order) (Order, error) {
	if err := order.Validate(); err != nil {
		return Order{}, err
	}

	repository.mu.Lock()
	defer repository.mu.Unlock()

	if _, ok := repository.orders[order.ID]; !ok {
		return Order{}, ErrNotFound
	}
	repository.orders[order.ID] = order
	return order, nil
}

func (repository *InMemoryRepository) Delete(id string) error {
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
