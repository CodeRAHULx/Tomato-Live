package dispatch

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
)

const (
	DefaultRadiusKm      = 5.0
	DefaultOfferTTL      = 30 * time.Second
	DefaultMaxCandidates = 100
	defaultWorkerCount   = 4
	defaultQueueSize     = 4096
)

type OfferStatus string

const (
	OfferPending   OfferStatus = "PENDING"
	OfferAccepted  OfferStatus = "ACCEPTED"
	OfferDeclined  OfferStatus = "DECLINED"
	OfferExpired   OfferStatus = "EXPIRED"
	OfferCancelled OfferStatus = "CANCELLED"
)

var (
	ErrOfferNotFound         = errors.New("dispatch offer not found")
	ErrOfferNotPending       = errors.New("dispatch offer is no longer pending")
	ErrOfferExpired          = errors.New("dispatch offer has expired")
	ErrForbiddenOffer        = errors.New("dispatch offer belongs to another rider")
	ErrOrderNotReady         = errors.New("order is not ready for dispatch")
	ErrOrderAlreadyAssigned  = errors.New("order is already assigned to a rider")
	ErrNoAvailableRiders     = errors.New("no available riders within radius")
	ErrRiderCapacityExceeded = errors.New("rider capacity exceeded")
	ErrMissingPickupLocation = errors.New("order pickup location is not configured")
	ErrInvalidLocation       = errors.New("invalid location coordinates")
	ErrInvalidRadius         = errors.New("radius_km must be positive")
)

type Offer struct {
	ID          int64       `json:"id"`
	OrderID     string      `json:"order_id"`
	Round       int         `json:"round"`
	RiderID     int64       `json:"rider_id"`
	Status      OfferStatus `json:"status"`
	DistanceKm  float64     `json:"distance_km"`
	OfferedAt   time.Time   `json:"offered_at"`
	ExpiresAt   time.Time   `json:"expires_at"`
	RespondedAt *time.Time  `json:"responded_at,omitempty"`
}

type PickupTarget struct {
	OrderID      string
	Status       orders.Status
	RiderID      *int64
	RestaurantID *int64
	Point        riders.Point
	HasPoint     bool
}

type AcceptResult struct {
	Order orders.Order `json:"order"`
	Offer Offer        `json:"offer"`
}

type DeclineResult struct {
	Offer     Offer  `json:"offer"`
	NextOffer *Offer `json:"next_offer,omitempty"`
}

type OrderDispatchState struct {
	Order  orders.Order `json:"order"`
	Offers []Offer      `json:"offers"`
}

type DispatchOptions struct {
	RadiusKm   float64
	ResetRound bool
}

type RiderLocator interface {
	Nearest(ctx context.Context, point riders.Point, radiusKm float64, limit int) ([]riders.NearbyRider, error)
}

type Store interface {
	SetRestaurantLocation(ctx context.Context, restaurantID int64, point riders.Point) error
	GetRestaurantLocation(ctx context.Context, restaurantID int64) (riders.Point, bool, error)
	GetPickupTarget(ctx context.Context, orderID string) (PickupTarget, error)
	ResetDispatchRound(ctx context.Context, orderID string) error
	TryCreateOffer(ctx context.Context, orderID string, now time.Time, ttl time.Duration, candidates []riders.NearbyRider) (Offer, error)
	AcceptOffer(ctx context.Context, offerID int64, riderID int64, now time.Time) (AcceptResult, error)
	DeclineOffer(ctx context.Context, offerID int64, riderID int64, now time.Time) (Offer, error)
	ExpireAndListReadyOrderIDs(ctx context.Context, now time.Time, limit int) ([]string, error)
	ListRiderOffers(ctx context.Context, riderID int64, status *OfferStatus, now time.Time) ([]Offer, error)
	GetOrderDispatch(ctx context.Context, orderID string) (OrderDispatchState, error)
}

type Config struct {
	RadiusKm        float64
	OfferTTL        time.Duration
	MaxCandidates   int
	Workers         int
	QueueSize       int
	Clock           func() time.Time
	OnOrderAssigned func(context.Context, orders.Order)
}

type Service struct {
	store           Store
	locator         RiderLocator
	radiusKm        float64
	offerTTL        time.Duration
	maxCandidates   int
	workers         int
	readyQueue      chan string
	clock           func() time.Time
	onOrderAssigned func(context.Context, orders.Order)
}

func NewService(store Store, locator RiderLocator, cfg Config) (*Service, error) {
	if store == nil {
		return nil, errors.New("dispatch store is required")
	}
	if locator == nil {
		return nil, errors.New("rider locator is required")
	}
	radiusKm := cfg.RadiusKm
	if radiusKm == 0 {
		radiusKm = DefaultRadiusKm
	}
	if math.IsNaN(radiusKm) || math.IsInf(radiusKm, 0) || radiusKm < 0 {
		return nil, ErrInvalidRadius
	}
	offerTTL := cfg.OfferTTL
	if offerTTL == 0 {
		offerTTL = DefaultOfferTTL
	}
	if offerTTL < 0 {
		return nil, errors.New("offer TTL must be positive")
	}
	maxCandidates := cfg.MaxCandidates
	if maxCandidates <= 0 {
		maxCandidates = DefaultMaxCandidates
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = defaultWorkerCount
	}
	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = defaultQueueSize
	}

	return &Service{
		store:           store,
		locator:         locator,
		radiusKm:        radiusKm,
		offerTTL:        offerTTL,
		maxCandidates:   maxCandidates,
		workers:         workers,
		readyQueue:      make(chan string, queueSize),
		clock:           cfg.Clock,
		onOrderAssigned: cfg.OnOrderAssigned,
	}, nil
}

func ValidatePoint(point riders.Point) error {
	if math.IsNaN(point.Lat) || math.IsInf(point.Lat, 0) || point.Lat < -90 || point.Lat > 90 {
		return ErrInvalidLocation
	}
	if math.IsNaN(point.Lng) || math.IsInf(point.Lng, 0) || point.Lng < -180 || point.Lng > 180 {
		return ErrInvalidLocation
	}
	return nil
}

func (service *Service) SetRestaurantLocation(ctx context.Context, restaurantID int64, point riders.Point) error {
	if restaurantID < 1 {
		return errors.New("restaurant id must be positive")
	}
	if err := ValidatePoint(point); err != nil {
		return err
	}
	return service.store.SetRestaurantLocation(ctx, restaurantID, point)
}

func (service *Service) GetRestaurantLocation(ctx context.Context, restaurantID int64) (riders.Point, bool, error) {
	return service.store.GetRestaurantLocation(ctx, restaurantID)
}

func (service *Service) DispatchOrder(ctx context.Context, orderID string) (Offer, error) {
	return service.DispatchOrderWithOptions(ctx, orderID, DispatchOptions{})
}

func (service *Service) DispatchOrderWithOptions(ctx context.Context, orderID string, opts DispatchOptions) (Offer, error) {
	radiusKm := service.radiusKm
	if opts.RadiusKm != 0 {
		if math.IsNaN(opts.RadiusKm) || math.IsInf(opts.RadiusKm, 0) || opts.RadiusKm < 0 {
			return Offer{}, ErrInvalidRadius
		}
		radiusKm = opts.RadiusKm
	}

	if opts.ResetRound {
		if err := service.store.ResetDispatchRound(ctx, orderID); err != nil {
			return Offer{}, err
		}
	}

	target, err := service.store.GetPickupTarget(ctx, orderID)
	if err != nil {
		return Offer{}, err
	}
	if target.RiderID != nil {
		return Offer{}, ErrOrderAlreadyAssigned
	}
	if target.Status != orders.StatusReady {
		return Offer{}, ErrOrderNotReady
	}
	if !target.HasPoint {
		return Offer{}, ErrMissingPickupLocation
	}

	candidates, err := service.locator.Nearest(ctx, target.Point, radiusKm, service.maxCandidates)
	if err != nil {
		return Offer{}, err
	}
	return service.store.TryCreateOffer(ctx, orderID, service.now(), service.offerTTL, candidates)
}

func (service *Service) AcceptOffer(ctx context.Context, offerID int64, riderID int64) (AcceptResult, error) {
	result, err := service.store.AcceptOffer(ctx, offerID, riderID, service.now())
	if errors.Is(err, ErrOfferExpired) && result.Offer.OrderID != "" {
		if _, dispatchErr := service.DispatchOrder(ctx, result.Offer.OrderID); dispatchErr != nil && !isExpectedDispatchNoOp(dispatchErr) {
			slog.WarnContext(ctx, "advance dispatch after expired accept failed", "order_id", result.Offer.OrderID, "error", dispatchErr)
		}
		return AcceptResult{}, ErrOfferExpired
	}
	if err != nil {
		return AcceptResult{}, err
	}
	if service.onOrderAssigned != nil {
		service.onOrderAssigned(ctx, result.Order)
	}
	return result, nil
}

func (service *Service) DeclineOffer(ctx context.Context, offerID int64, riderID int64) (DeclineResult, error) {
	offer, err := service.store.DeclineOffer(ctx, offerID, riderID, service.now())
	if errors.Is(err, ErrOfferExpired) {
		if offer.OrderID != "" {
			if _, dispatchErr := service.DispatchOrder(ctx, offer.OrderID); dispatchErr != nil && !isExpectedDispatchNoOp(dispatchErr) {
				slog.WarnContext(ctx, "advance dispatch after expired decline failed", "order_id", offer.OrderID, "error", dispatchErr)
			}
		}
		return DeclineResult{}, ErrOfferExpired
	}
	if err != nil {
		return DeclineResult{}, err
	}

	result := DeclineResult{Offer: offer}
	nextOffer, dispatchErr := service.DispatchOrder(ctx, offer.OrderID)
	if dispatchErr == nil {
		result.NextOffer = &nextOffer
	} else if !isExpectedDispatchNoOp(dispatchErr) {
		slog.WarnContext(ctx, "advance dispatch after decline failed", "order_id", offer.OrderID, "error", dispatchErr)
	}
	return result, nil
}

func (service *Service) ListRiderOffers(ctx context.Context, riderID int64, status *OfferStatus) ([]Offer, error) {
	return service.store.ListRiderOffers(ctx, riderID, status, service.now())
}

func (service *Service) GetOrderDispatch(ctx context.Context, orderID string) (OrderDispatchState, error) {
	return service.store.GetOrderDispatch(ctx, orderID)
}

// Enqueue submits an order ID for asynchronous dispatch without blocking the caller.
// If the bounded in-memory queue is full, the durable database sweeper recovers the order on its next tick.
func (service *Service) Enqueue(orderID string) {
	if orderID == "" || service.readyQueue == nil {
		return
	}
	select {
	case service.readyQueue <- orderID:
	default:
		slog.Warn("dispatch ready queue full; order will be picked up by database sweeper", "order_id", orderID)
	}
}

func (service *Service) ProcessPending(ctx context.Context) error {
	orderIDs, err := service.store.ExpireAndListReadyOrderIDs(ctx, service.now(), 500)
	if err != nil {
		return err
	}
	for _, orderID := range orderIDs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, err := service.DispatchOrder(ctx, orderID); err != nil && !isExpectedDispatchNoOp(err) {
			slog.ErrorContext(ctx, "dispatch pending order failed", "order_id", orderID, "error", err)
		}
	}
	return nil
}

func (service *Service) Start(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}

	var workersWG sync.WaitGroup
	for i := 0; i < service.workers; i++ {
		workersWG.Add(1)
		go func() {
			defer workersWG.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case orderID := <-service.readyQueue:
					if _, err := service.DispatchOrder(ctx, orderID); err != nil && !isExpectedDispatchNoOp(err) && ctx.Err() == nil {
						slog.ErrorContext(ctx, "async dispatch worker failed", "order_id", orderID, "error", err)
					}
				}
			}
		}()
	}

	// Recover any pending or expired READY orders immediately upon startup.
	if err := service.ProcessPending(ctx); err != nil && ctx.Err() == nil {
		slog.ErrorContext(ctx, "initial dispatch sweep failed", "error", err)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			workersWG.Wait()
			return
		case <-ticker.C:
			if err := service.ProcessPending(ctx); err != nil && ctx.Err() == nil {
				slog.ErrorContext(ctx, "dispatch sweeper tick failed", "error", err)
			}
		}
	}
}

func (service *Service) now() time.Time {
	if service.clock != nil {
		return service.clock().UTC()
	}
	return time.Time{}
}

func isExpectedDispatchNoOp(err error) bool {
	return errors.Is(err, ErrOrderNotReady) ||
		errors.Is(err, ErrOrderAlreadyAssigned) ||
		errors.Is(err, ErrNoAvailableRiders) ||
		errors.Is(err, ErrMissingPickupLocation) ||
		errors.Is(err, orders.ErrNotFound)
}
