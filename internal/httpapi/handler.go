package httpapi

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"math"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/dispatch"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
	"github.com/CodeRAHULx/Tomato-Live/internal/support"
	"github.com/CodeRAHULx/Tomato-Live/internal/tracking"
)

const maxOrderRequestBytes = 1 << 20
const defaultOrderPageSize = 50
const defaultTrackingHeartbeat = 15 * time.Second

type HandlerOptions struct {
	Repository           orders.Repository
	AuthService          *auth.Service
	EnableEval           bool
	ReadinessCheck       func(context.Context) error
	LocationStore        *riders.Store
	Dispatcher           *dispatch.Service
	PaymentProcessor     orders.PaymentProcessor
	PaymentWebhookSecret string
	TrackingHub          *tracking.Hub
	HeartbeatInterval    time.Duration
	SupportService       *support.Service
	AuthRateLimiter      *RateLimiter
	SupportRateLimiter   *RateLimiter
	Now                  func() time.Time
}

func NewHandler(repository orders.Repository) http.Handler {
	return NewHandlerWithReadiness(repository, nil)
}

func NewHandlerWithReadiness(repository orders.Repository, readinessCheck func(context.Context) error) http.Handler {
	return newHandler(HandlerOptions{
		Repository:     repository,
		ReadinessCheck: readinessCheck,
	})
}

func NewHandlerWithAuth(repository orders.Repository, authService *auth.Service, readinessCheck func(context.Context) error) http.Handler {
	if authService == nil {
		panic("auth service is required")
	}
	return newHandler(HandlerOptions{
		Repository:     repository,
		AuthService:    authService,
		ReadinessCheck: readinessCheck,
	})
}

func NewHandlerWithEval(repository orders.Repository, authService *auth.Service, enableEval bool, readinessCheck func(context.Context) error, locationStores ...*riders.Store) http.Handler {
	if authService == nil {
		panic("auth service is required")
	}
	var locationStore *riders.Store
	if len(locationStores) > 0 {
		locationStore = locationStores[0]
	}
	return newHandler(HandlerOptions{
		Repository:     repository,
		AuthService:    authService,
		EnableEval:     enableEval,
		ReadinessCheck: readinessCheck,
		LocationStore:  locationStore,
	})
}

func NewHandlerWithDispatch(
	repository orders.Repository,
	authService *auth.Service,
	enableEval bool,
	readinessCheck func(context.Context) error,
	locationStore *riders.Store,
	dispatcher *dispatch.Service,
) http.Handler {
	if authService == nil {
		panic("auth service is required")
	}
	return newHandler(HandlerOptions{
		Repository:     repository,
		AuthService:    authService,
		EnableEval:     enableEval,
		ReadinessCheck: readinessCheck,
		LocationStore:  locationStore,
		Dispatcher:     dispatcher,
	})
}

func NewHandlerWithOptions(opts HandlerOptions) http.Handler {
	return newHandler(opts)
}

func newHandler(opts HandlerOptions) http.Handler {
	if opts.Repository == nil {
		panic("orders repository is required")
	}
	repository := opts.Repository
	authService := opts.AuthService
	enableEval := opts.EnableEval
	readinessCheck := opts.ReadinessCheck
	locationStore := opts.LocationStore
	dispatcher := opts.Dispatcher
	paymentProcessor := opts.PaymentProcessor
	if paymentProcessor == nil {
		if processor, ok := repository.(orders.PaymentProcessor); ok {
			paymentProcessor = processor
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health)
	mux.HandleFunc("/healthz", methodNotAllowed)
	mux.HandleFunc("GET /readyz", ready(readinessCheck))
	mux.HandleFunc("/readyz", methodNotAllowed)
	mux.HandleFunc("GET /docs", serveDocs)
	mux.HandleFunc("/docs", methodNotAllowed)
	mux.HandleFunc("GET /openapi.yaml", serveOpenAPISpec)
	mux.HandleFunc("/openapi.yaml", methodNotAllowed)
	if authService != nil {
		registerAuthRoutes(mux, authService, opts.AuthRateLimiter)
	}
	if enableEval {
		mux.HandleFunc("POST /api/eval/actors", createEvalActors(authService, locationStore, dispatcher))
		mux.HandleFunc("/api/eval/actors", methodNotAllowed)
	}
	if authService != nil && locationStore != nil {
		mux.Handle("POST /api/riders/{id}/location",
			RequireAuth(authService)(RequireRole(auth.RoleRider)(updateRiderLocation(locationStore, repository, dispatcher, opts.TrackingHub))),
		)
		mux.Handle("/api/riders/{id}/location", http.HandlerFunc(methodNotAllowed))
	}
	if paymentProcessor != nil {
		mux.HandleFunc("POST /api/payments/webhook", handlePaymentWebhook(paymentProcessor, opts.PaymentWebhookSecret, opts.Now))
		mux.HandleFunc("/api/payments/webhook", methodNotAllowed)
	}
	if dispatcher != nil {
		registerDispatchRoutes(mux, repository, authService, dispatcher)
	}
	if authService != nil && opts.TrackingHub != nil {
		heartbeat := opts.HeartbeatInterval
		if heartbeat <= 0 {
			heartbeat = defaultTrackingHeartbeat
		}
		mux.Handle("GET /api/orders/{id}/track",
			RequireAuth(authService)(trackOrder(repository, locationStore, dispatcher, opts.TrackingHub, heartbeat)),
		)
		mux.Handle("/api/orders/{id}/track", http.HandlerFunc(methodNotAllowed))
	}
	if authService != nil && opts.SupportService != nil {
		mux.Handle("POST /api/support/ask",
			RequireAuth(authService)(RequireRole(auth.RoleCustomer)(
				rateLimitByUser(opts.SupportRateLimiter, "support_ask", askSupport(repository, opts.SupportService)),
			)),
		)
		mux.Handle("/api/support/ask", http.HandlerFunc(methodNotAllowed))
		mux.Handle("GET /api/admin/orders/delays",
			RequireAuth(authService)(RequireRole(auth.RoleAdmin)(listOrderDelays(repository, opts.SupportService))),
		)
		mux.Handle("/api/admin/orders/delays", http.HandlerFunc(methodNotAllowed))
	}
	registerOrderRoutes(mux, "/orders", repository, authService, dispatcher, opts.TrackingHub, locationStore)
	registerOrderRoutes(mux, "/api/orders", repository, authService, dispatcher, opts.TrackingHub, locationStore)
	mux.HandleFunc("/", notFound)
	return requestLogging(mux)
}

func registerAuthRoutes(mux *http.ServeMux, service *auth.Service, limiter *RateLimiter) {
	mux.Handle("POST /api/auth/register", rateLimitByIP(limiter, "auth_register", registerUser(service)))
	mux.HandleFunc("/api/auth/register", methodNotAllowed)
	mux.Handle("POST /api/auth/login", rateLimitByIP(limiter, "auth_login", loginUser(service)))
	mux.HandleFunc("/api/auth/login", methodNotAllowed)
}

type principalContextKey struct{}

type Principal struct {
	UserID int64
	Role   auth.Role
}

func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	principal, ok := ctx.Value(principalContextKey{}).(Principal)
	return principal, ok
}

func RequireAuth(service *auth.Service) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authorization := strings.TrimSpace(r.Header.Get("Authorization"))
			const bearerPrefix = "Bearer "
			if !strings.HasPrefix(authorization, bearerPrefix) {
				writeError(w, http.StatusUnauthorized, "invalid_token", "missing or invalid bearer token")
				return
			}
			tokenString := strings.TrimSpace(strings.TrimPrefix(authorization, bearerPrefix))
			if tokenString == "" {
				writeError(w, http.StatusUnauthorized, "invalid_token", "missing or invalid bearer token")
				return
			}
			claims, err := service.ParseToken(tokenString)
			if err != nil {
				writeError(w, http.StatusUnauthorized, "invalid_token", "missing or invalid bearer token")
				return
			}
			userID, err := strconv.ParseInt(claims.Subject, 10, 64)
			if err != nil || userID < 1 {
				writeError(w, http.StatusUnauthorized, "invalid_token", "missing or invalid bearer token")
				return
			}
			ctx := context.WithValue(r.Context(), principalContextKey{}, Principal{
				UserID: userID,
				Role:   claims.Role,
			})
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func RequireRole(roles ...auth.Role) func(http.Handler) http.Handler {
	allowed := make(map[auth.Role]struct{}, len(roles))
	for _, role := range roles {
		allowed[role] = struct{}{}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			principal, ok := PrincipalFromContext(r.Context())
			if !ok {
				writeError(w, http.StatusForbidden, "forbidden", "not allowed")
				return
			}
			if _, ok := allowed[principal.Role]; !ok {
				writeError(w, http.StatusForbidden, "forbidden", "not allowed")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func OwnsRider(r *http.Request, riderID string) bool {
	principal, ok := PrincipalFromContext(r.Context())
	if !ok || principal.Role != auth.RoleRider {
		return false
	}
	riderUserID, err := strconv.ParseInt(riderID, 10, 64)
	return err == nil && riderUserID == principal.UserID
}

func protectedHandler(authService *auth.Service, next http.Handler) http.Handler {
	if authService == nil {
		return next
	}
	return RequireAuth(authService)(next)
}

func protectedMethodHandler(authService *auth.Service) http.Handler {
	return http.HandlerFunc(methodNotAllowed)
}

func requestLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			if recovered := recover(); recovered != nil {
				slog.ErrorContext(r.Context(), "panic while handling HTTP request",
					"panic", recovered,
					"stack", string(debug.Stack()),
				)
				if !recorder.wroteHeader {
					writeError(recorder, http.StatusInternalServerError, "internal_error", "internal server error")
				}
			}
			slog.InfoContext(r.Context(), "HTTP request completed",
				"method", r.Method,
				"path", r.URL.Path,
				"status", recorder.status,
				"duration_ms", time.Since(started).Milliseconds(),
			)
		}()
		next.ServeHTTP(recorder, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (recorder *statusRecorder) WriteHeader(status int) {
	if recorder.wroteHeader {
		return
	}
	recorder.status = status
	recorder.wroteHeader = true
	recorder.ResponseWriter.WriteHeader(status)
}

func (recorder *statusRecorder) Write(body []byte) (int, error) {
	if !recorder.wroteHeader {
		recorder.WriteHeader(http.StatusOK)
	}
	return recorder.ResponseWriter.Write(body)
}

func (recorder *statusRecorder) Unwrap() http.ResponseWriter {
	return recorder.ResponseWriter
}

func ready(check func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if check != nil {
			if err := check(r.Context()); err != nil {
				writeError(w, http.StatusServiceUnavailable, "not_ready", "service dependency unavailable")
				return
			}
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	}
}

func registerOrderRoutes(
	mux *http.ServeMux,
	path string,
	repository orders.Repository,
	authService *auth.Service,
	dispatcher *dispatch.Service,
	trackingHub *tracking.Hub,
	locationStore *riders.Store,
) {
	mux.Handle("POST "+path, protectedHandler(authService, createOrder(repository)))
	mux.Handle(path, protectedMethodHandler(authService))
	mux.Handle("GET "+path, protectedHandler(authService, listOrders(repository)))
	mux.Handle("GET "+path+"/{id}", protectedHandler(authService, getOrder(repository)))
	statusHandler := updateOrderStatus(repository, dispatcher, trackingHub, locationStore)
	mux.Handle("POST "+path+"/{id}/status", protectedHandler(authService, statusHandler))
	mux.Handle("PUT "+path+"/{id}", protectedHandler(authService, statusHandler))
	mux.Handle("PATCH "+path+"/{id}", protectedHandler(authService, statusHandler))
	mux.Handle("DELETE "+path+"/{id}", protectedHandler(authService, deleteOrder(repository)))
	mux.Handle(path+"/{id}", protectedMethodHandler(authService))
	if dispatcher != nil {
		mux.Handle("POST "+path+"/{id}/dispatch", protectedHandler(authService, requireRolesIfAuth(authService, dispatchOrder(repository, dispatcher), auth.RoleRestaurant, auth.RoleAdmin)))
		mux.Handle("GET "+path+"/{id}/dispatch", protectedHandler(authService, getOrderDispatch(dispatcher)))
		mux.Handle(path+"/{id}/dispatch", protectedMethodHandler(authService))
	}
}

func registerDispatchRoutes(mux *http.ServeMux, repository orders.Repository, authService *auth.Service, dispatcher *dispatch.Service) {
	_ = repository
	mux.Handle("POST /api/restaurants/{id}/location",
		protectedHandler(authService, requireRolesIfAuth(authService, setRestaurantLocation(dispatcher), auth.RoleRestaurant, auth.RoleAdmin)),
	)
	mux.Handle("PUT /api/restaurants/{id}/location",
		protectedHandler(authService, requireRolesIfAuth(authService, setRestaurantLocation(dispatcher), auth.RoleRestaurant, auth.RoleAdmin)),
	)
	mux.Handle("/api/restaurants/{id}/location", http.HandlerFunc(methodNotAllowed))

	mux.Handle("GET /api/riders/{id}/offers",
		protectedHandler(authService, requireRolesIfAuth(authService, listRiderOffers(dispatcher), auth.RoleRider, auth.RoleAdmin)),
	)
	mux.Handle("/api/riders/{id}/offers", http.HandlerFunc(methodNotAllowed))

	mux.Handle("POST /api/riders/{id}/offers/{offerId}/accept",
		protectedHandler(authService, requireRolesIfAuth(authService, acceptRiderOffer(dispatcher, true), auth.RoleRider)),
	)
	mux.Handle("/api/riders/{id}/offers/{offerId}/accept", http.HandlerFunc(methodNotAllowed))

	mux.Handle("POST /api/riders/{id}/offers/{offerId}/decline",
		protectedHandler(authService, requireRolesIfAuth(authService, declineRiderOffer(dispatcher, true), auth.RoleRider)),
	)
	mux.Handle("/api/riders/{id}/offers/{offerId}/decline", http.HandlerFunc(methodNotAllowed))

	mux.Handle("POST /api/dispatch/offers/{offerId}/accept",
		protectedHandler(authService, requireRolesIfAuth(authService, acceptRiderOffer(dispatcher, false), auth.RoleRider)),
	)
	mux.Handle("/api/dispatch/offers/{offerId}/accept", http.HandlerFunc(methodNotAllowed))

	mux.Handle("POST /api/dispatch/offers/{offerId}/decline",
		protectedHandler(authService, requireRolesIfAuth(authService, declineRiderOffer(dispatcher, false), auth.RoleRider)),
	)
	mux.Handle("/api/dispatch/offers/{offerId}/decline", http.HandlerFunc(methodNotAllowed))
}

func requireRolesIfAuth(authService *auth.Service, next http.Handler, roles ...auth.Role) http.Handler {
	if authService == nil {
		return next
	}
	return RequireRole(roles...)(next)
}

func OwnsRestaurant(r *http.Request, restaurantID string) bool {
	principal, ok := PrincipalFromContext(r.Context())
	if !ok || principal.Role != auth.RoleRestaurant {
		return false
	}
	parsedID, err := strconv.ParseInt(restaurantID, 10, 64)
	return err == nil && parsedID == principal.UserID
}

func health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]string{"status": "ok"}); err != nil {
		log.Printf("encode health response: %v", err)
	}
}

func notFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "not_found", "route not found")
}

func methodNotAllowed(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
}

type flexInt64 int64

func (value *flexInt64) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "null" {
		return errors.New("integer value cannot be null")
	}
	if strings.HasPrefix(trimmed, `"`) && strings.HasSuffix(trimmed, `"`) {
		var text string
		if err := json.Unmarshal(data, &text); err != nil {
			return err
		}
		parsed, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
		if err != nil {
			return err
		}
		*value = flexInt64(parsed)
		return nil
	}
	var parsed int64
	if err := json.Unmarshal(data, &parsed); err != nil {
		return err
	}
	*value = flexInt64(parsed)
	return nil
}

type orderRequest struct {
	Customer     string        `json:"customer"`
	CustomerName string        `json:"customer_name"`
	Status       orders.Status `json:"status"`
	RestaurantID *flexInt64    `json:"restaurant_id"`
	PickupLat    *float64      `json:"pickup_lat"`
	PickupLng    *float64      `json:"pickup_lng"`
	DeliveryLat  *float64      `json:"delivery_lat"`
	DeliveryLng  *float64      `json:"delivery_lng"`
	Total        *int          `json:"total"`
}

type dispatchOrderRequest struct {
	RadiusKm   *float64 `json:"radius_km"`
	ResetRound bool     `json:"reset_round"`
}

type authRegisterRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
	Role     string `json:"role"`
}

type authLoginRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

type riderLocationRequest struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
}

type evalActorsRequest struct {
	Riders        int          `json:"riders"`
	Restaurants   int          `json:"restaurants"`
	Customers     int          `json:"customers"`
	Near          evalLocation `json:"near"`
	RiderCapacity int          `json:"rider_capacity"`
}

type evalLocation struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

type evalRiderResponse struct {
	ID       int64  `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type evalRestaurantResponse struct {
	ID    int64  `json:"id"`
	Token string `json:"token"`
}

type evalCustomerResponse struct {
	ID    int64  `json:"id"`
	Token string `json:"token"`
}

type evalActorsResponse struct {
	Riders      []evalRiderResponse      `json:"riders"`
	Restaurants []evalRestaurantResponse `json:"restaurants"`
	Customers   []evalCustomerResponse   `json:"customers"`
}

type authUserResponse struct {
	ID    int64     `json:"id"`
	Email string    `json:"email"`
	Role  auth.Role `json:"role"`
}

func registerUser(service *auth.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request authRegisterRequest
		if err := decodeJSON(r, &request); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "request body is invalid")
			return
		}

		user, err := service.Register(r.Context(), request.Email, request.Password, request.Role)
		switch {
		case errors.Is(err, auth.ErrInvalidEmail):
			writeError(w, http.StatusBadRequest, "validation_error", "email is invalid")
		case errors.Is(err, auth.ErrInvalidPassword):
			writeError(w, http.StatusBadRequest, "validation_error", "password must be 8 to 72 bytes")
		case errors.Is(err, auth.ErrInvalidRole):
			writeError(w, http.StatusBadRequest, "validation_error", "role is invalid")
		case errors.Is(err, auth.ErrAdminRegistration):
			writeError(w, http.StatusForbidden, "forbidden", "admin registration is not allowed")
		case errors.Is(err, auth.ErrEmailExists):
			writeError(w, http.StatusConflict, "duplicate_email", "email is already registered")
		case err != nil:
			slog.ErrorContext(r.Context(), "register user failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not register user")
		default:
			writeJSON(w, http.StatusCreated, authUserResponse{
				ID:    user.ID,
				Email: user.Email,
				Role:  user.Role,
			})
		}
	}
}

func loginUser(service *auth.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request authLoginRequest
		if err := decodeJSON(r, &request); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "request body is invalid")
			return
		}

		token, err := service.Login(r.Context(), request.Email, request.Password)
		if errors.Is(err, auth.ErrInvalidCredentials) {
			writeError(w, http.StatusUnauthorized, "invalid_credentials", "invalid email or password")
			return
		}
		if err != nil {
			slog.ErrorContext(r.Context(), "user login failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not log in")
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, struct {
			Token string `json:"token"`
		}{Token: token})
	}
}

func updateRiderLocation(
	store *riders.Store,
	repository orders.Repository,
	dispatcher *dispatch.Service,
	trackingHub *tracking.Hub,
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request riderLocationRequest
		if err := decodeJSON(r, &request); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "request body is invalid")
			return
		}
		if request.Lat == nil || request.Lng == nil {
			writeError(w, http.StatusBadRequest, "validation_error", "lat and lng are required")
			return
		}
		point := riders.Point{Lat: *request.Lat, Lng: *request.Lng}
		if err := dispatch.ValidatePoint(point); err != nil {
			writeError(w, http.StatusBadRequest, "validation_error", "lat or lng is out of range")
			return
		}
		riderIDText := r.PathValue("id")
		if !OwnsRider(r, riderIDText) {
			writeError(w, http.StatusForbidden, "forbidden", "not allowed")
			return
		}
		riderID, err := strconv.ParseInt(riderIDText, 10, 64)
		if err != nil || riderID < 1 {
			writeError(w, http.StatusBadRequest, "invalid_request", "rider id is invalid")
			return
		}
		if err := store.Ping(r.Context(), riderID, point); err != nil {
			slog.ErrorContext(r.Context(), "update rider location failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not update rider location")
			return
		}
		if trackingHub != nil {
			if lister, ok := repository.(orders.ActiveOrderLister); ok {
				activeOrders, listErr := lister.ActiveOrdersByRider(r.Context(), riderID)
				if listErr != nil {
					slog.WarnContext(r.Context(), "list active rider orders for tracking failed", "rider_id", riderID, "error", listErr)
				} else {
					for _, order := range activeOrders {
						event := BuildTrackingEvent(r.Context(), "location", order, store, dispatcher, &point)
						trackingHub.Publish(order.ID, event)
					}
				}
			}
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "online"})
	})
}

func createEvalActors(service *auth.Service, locationStore *riders.Store, dispatcher *dispatch.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request evalActorsRequest
		if err := decodeJSON(r, &request); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "request body is invalid")
			return
		}
		if request.Riders < 0 || request.Restaurants < 0 || request.Customers < 0 ||
			request.Riders > 500 || request.Restaurants > 500 || request.Customers > 500 ||
			request.Riders+request.Restaurants+request.Customers > 500 {
			writeError(w, http.StatusBadRequest, "validation_error", "actor counts must be non-negative and total at most 500")
			return
		}
		if request.RiderCapacity < 1 {
			writeError(w, http.StatusBadRequest, "validation_error", "rider_capacity must be positive")
			return
		}
		if request.Near.Lat < -90 || request.Near.Lat > 90 || request.Near.Lng < -180 || request.Near.Lng > 180 {
			writeError(w, http.StatusBadRequest, "validation_error", "near location is invalid")
			return
		}

		response := evalActorsResponse{
			Riders:      make([]evalRiderResponse, 0, request.Riders),
			Restaurants: make([]evalRestaurantResponse, 0, request.Restaurants),
			Customers:   make([]evalCustomerResponse, 0, request.Customers),
		}

		for index := 0; index < request.Riders; index++ {
			email, password, err := randomEvalCredentials("rider", index)
			if err != nil {
				writeEvalInternalError(w, r, "create eval riders", err)
				return
			}
			user, err := service.RegisterRider(r.Context(), email, password, request.RiderCapacity)
			if err != nil {
				writeEvalInternalError(w, r, "create eval rider", err)
				return
			}
			token, err := service.Login(r.Context(), email, password)
			if err != nil {
				writeEvalInternalError(w, r, "login eval rider", err)
				return
			}
			if locationStore != nil {
				latOffset, lngOffset, err := randomEvalOffsets()
				if err != nil {
					writeEvalInternalError(w, r, "generate eval rider location", err)
					return
				}
				if err := locationStore.Ping(r.Context(), user.ID, riders.Point{
					Lat: request.Near.Lat + latOffset,
					Lng: request.Near.Lng + lngOffset,
				}); err != nil {
					writeEvalInternalError(w, r, "set eval rider location", err)
					return
				}
			}
			response.Riders = append(response.Riders, evalRiderResponse{
				ID: user.ID, Token: token, Capacity: request.RiderCapacity,
			})
		}

		for index := 0; index < request.Restaurants; index++ {
			email, password, err := randomEvalCredentials("restaurant", index)
			if err != nil {
				writeEvalInternalError(w, r, "create eval restaurants", err)
				return
			}
			user, err := service.Register(r.Context(), email, password, string(auth.RoleRestaurant))
			if err != nil {
				writeEvalInternalError(w, r, "create eval restaurant", err)
				return
			}
			token, err := service.Login(r.Context(), email, password)
			if err != nil {
				writeEvalInternalError(w, r, "login eval restaurant", err)
				return
			}
			if dispatcher != nil {
				if err := dispatcher.SetRestaurantLocation(r.Context(), user.ID, riders.Point{
					Lat: request.Near.Lat,
					Lng: request.Near.Lng,
				}); err != nil {
					writeEvalInternalError(w, r, "set eval restaurant location", err)
					return
				}
			}
			response.Restaurants = append(response.Restaurants, evalRestaurantResponse{
				ID: user.ID, Token: token,
			})
		}

		for index := 0; index < request.Customers; index++ {
			email, password, err := randomEvalCredentials("customer", index)
			if err != nil {
				writeEvalInternalError(w, r, "create eval customers", err)
				return
			}
			user, err := service.Register(r.Context(), email, password, string(auth.RoleCustomer))
			if err != nil {
				writeEvalInternalError(w, r, "create eval customer", err)
				return
			}
			token, err := service.Login(r.Context(), email, password)
			if err != nil {
				writeEvalInternalError(w, r, "login eval customer", err)
				return
			}
			response.Customers = append(response.Customers, evalCustomerResponse{
				ID: user.ID, Token: token,
			})
		}

		writeJSON(w, http.StatusOK, response)
	}
}

func randomEvalCredentials(role string, index int) (email string, password string, err error) {
	randomBytes := make([]byte, 16)
	if _, err := rand.Read(randomBytes); err != nil {
		return "", "", err
	}
	randomID := hex.EncodeToString(randomBytes)
	email = "eval-" + role + "-" + randomID + "@example.test"
	password = hex.EncodeToString(randomBytes) + "Eval"
	return email, password, nil
}

func randomEvalOffsets() (latOffset float64, lngOffset float64, err error) {
	randomBytes := make([]byte, 2)
	if _, err := rand.Read(randomBytes); err != nil {
		return 0, 0, err
	}
	latOffset = (float64(randomBytes[0])/255.0)*0.002 - 0.001
	lngOffset = (float64(randomBytes[1])/255.0)*0.002 - 0.001
	return latOffset, lngOffset, nil
}

func writeEvalInternalError(w http.ResponseWriter, r *http.Request, operation string, err error) {
	slog.ErrorContext(r.Context(), operation+" failed", "error", err)
	writeError(w, http.StatusInternalServerError, "internal_error", "could not create evaluation actors")
}
func createOrder(repository orders.Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var restaurantIDPtr *int64
		request, err := decodeOrderRequest(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		customer := firstCustomer(request.Customer, request.CustomerName)
		if customer == "" {
			writeError(w, http.StatusBadRequest, "validation_error", "customer is required")
			return
		}
		if err := validateOrderExtras(request); err != nil {
			writeError(w, http.StatusBadRequest, "validation_error", err.Error())
			return
		}
		if request.RestaurantID != nil {
			val := int64(*request.RestaurantID)
			restaurantIDPtr = &val
		}

		newOrder := orders.Order{
			Customer:     customer,
			CustomerName: customer,
			Status:       orders.StatusPlaced,
			RestaurantID: restaurantIDPtr,
			PickupLat:    request.PickupLat,
			PickupLng:    request.PickupLng,
			DeliveryLat:  request.DeliveryLat,
			DeliveryLng:  request.DeliveryLng,
		}
		if request.Total != nil {
			newOrder.Total = *request.Total
		}
		if principal, ok := PrincipalFromContext(r.Context()); ok {
			switch principal.Role {
			case auth.RoleCustomer:
				id := principal.UserID
				newOrder.CustomerID = &id
			case auth.RoleAdmin:
				// Admins may create orders on behalf of customers.
			default:
				writeError(w, http.StatusForbidden, "forbidden", "only customers or admins can create orders")
				return
			}
		}

		order, _, err := repository.CreateIdempotent(r.Context(), r.Header.Get("Idempotency-Key"), newOrder)
		if errors.Is(err, orders.ErrInvalidIdempotencyKey) {
			writeError(w, http.StatusBadRequest, "validation_error", "a valid Idempotency-Key header is required")
			return
		}
		if errors.Is(err, orders.ErrInvalidOrder) {
			writeError(w, http.StatusBadRequest, "validation_error", err.Error())
			return
		}
		if errors.Is(err, orders.ErrIdempotencyConflict) {
			writeError(w, http.StatusConflict, "idempotency_conflict", err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not create order")
			return
		}
		writeJSON(w, http.StatusCreated, order)
	}
}

func listOrders(repository orders.Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		limit := defaultOrderPageSize
		if value := r.URL.Query().Get("limit"); value != "" {
			parsed, err := strconv.Atoi(value)
			if err != nil || parsed < 1 || parsed > orders.MaxPageSize {
				writeError(w, http.StatusBadRequest, "validation_error", "limit must be between 1 and 100")
				return
			}
			limit = parsed
		}
		var afterID int64
		if value := r.URL.Query().Get("after_id"); value != "" {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 1 {
				writeError(w, http.StatusBadRequest, "validation_error", "after_id must be a positive order ID")
				return
			}
			afterID = parsed
		}

		var result []orders.Order
		var err error
		if principal, ok := PrincipalFromContext(r.Context()); ok && principal.Role != auth.RoleAdmin {
			var scope orders.OrderScope
			id := principal.UserID
			switch principal.Role {
			case auth.RoleCustomer:
				scope.CustomerID = &id
			case auth.RoleRestaurant:
				scope.RestaurantID = &id
			case auth.RoleRider:
				scope.RiderID = &id
			}
			if scopedRepo, hasScoped := repository.(orders.ScopedLister); hasScoped {
				result, err = scopedRepo.ListScoped(r.Context(), afterID, limit, scope)
			} else {
				result, err = repository.List(r.Context(), afterID, limit)
			}
		} else {
			result, err = repository.List(r.Context(), afterID, limit)
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not list orders")
			return
		}
		if len(result) > limit {
			result = result[:limit]
			w.Header().Set("X-Next-Cursor", result[len(result)-1].ID)
		}
		writeJSON(w, http.StatusOK, result)
	}
}

func getOrder(repository orders.Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		order, err := repository.Get(r.Context(), r.PathValue("id"))
		if errors.Is(err, orders.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "order not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not get order")
			return
		}
		if principal, ok := PrincipalFromContext(r.Context()); ok && !canViewOrder(principal, order) {
			writeError(w, http.StatusForbidden, "forbidden", "not allowed")
			return
		}
		writeJSON(w, http.StatusOK, order)
	}
}

func canViewOrder(principal Principal, order orders.Order) bool {
	switch principal.Role {
	case auth.RoleAdmin:
		return true
	case auth.RoleCustomer:
		return order.CustomerID != nil && *order.CustomerID == principal.UserID
	case auth.RoleRestaurant:
		return order.RestaurantID != nil && *order.RestaurantID == principal.UserID
	case auth.RoleRider:
		return order.RiderID != nil && *order.RiderID == principal.UserID
	default:
		return false
	}
}

func updateOrderStatus(
	repository orders.Repository,
	dispatcher *dispatch.Service,
	trackingHub *tracking.Hub,
	locationStore *riders.Store,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Status orders.Status `json:"status"`
		}
		if err := decodeJSON(r, &request); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "request body is invalid")
			return
		}
		if request.Status == "" {
			writeError(w, http.StatusBadRequest, "validation_error", "status is required")
			return
		}
		principal, ok := PrincipalFromContext(r.Context())
		if !ok {
			writeError(w, http.StatusUnauthorized, "invalid_token", "missing or invalid bearer token")
			return
		}

		id := r.PathValue("id")
		order, err := repository.Get(r.Context(), id)
		if errors.Is(err, orders.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "order not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not get order")
			return
		}

		expectedStatus := order.Status
		next, transitionErr := order.Status.Transition(request.Status)
		if errors.Is(transitionErr, orders.ErrUnknownStatus) {
			writeError(w, http.StatusBadRequest, "validation_error", transitionErr.Error())
			return
		}
		if errors.Is(transitionErr, orders.ErrInvalidTransition) {
			writeError(w, http.StatusConflict, "invalid_transition", transitionErr.Error())
			return
		}
		allowed := false
		switch next {
		case orders.StatusAccepted:
			allowed = principal.Role == auth.RoleRestaurant && order.RestaurantID != nil && *order.RestaurantID == principal.UserID
		case orders.StatusReady:
			allowed = principal.Role == auth.RoleRestaurant && order.RestaurantID != nil && *order.RestaurantID == principal.UserID
		case orders.StatusPickedUp, orders.StatusDelivered:
			allowed = principal.Role == auth.RoleRider && order.RiderID != nil && *order.RiderID == principal.UserID
		case orders.StatusCancelled:
			switch principal.Role {
			case auth.RoleCustomer:
				allowed = expectedStatus == orders.StatusPlaced && order.CustomerID != nil && *order.CustomerID == principal.UserID
			case auth.RoleRestaurant:
				allowed = (expectedStatus == orders.StatusPlaced || expectedStatus == orders.StatusAccepted) && order.RestaurantID != nil && *order.RestaurantID == principal.UserID
			case auth.RoleAdmin:
				allowed = expectedStatus == orders.StatusPlaced || expectedStatus == orders.StatusAccepted || expectedStatus == orders.StatusReady
			}
		}
		if !allowed {
			writeError(w, http.StatusForbidden, "forbidden", "not allowed")
			return
		}
		if next == orders.StatusAccepted && order.PaidAt == nil {
			writeError(w, http.StatusConflict, "payment_required", orders.ErrPaymentRequired.Error())
			return
		}
		order.Status = next

		order, err = repository.Update(r.Context(), order, expectedStatus)
		if err != nil {
			if errors.Is(err, orders.ErrInvalidOrder) {
				writeError(w, http.StatusBadRequest, "validation_error", err.Error())
				return
			}
			if errors.Is(err, orders.ErrPaymentRequired) {
				writeError(w, http.StatusConflict, "payment_required", orders.ErrPaymentRequired.Error())
				return
			}
			if errors.Is(err, orders.ErrOrderConflict) {
				writeError(w, http.StatusConflict, "order_conflict", "order was modified by another request")
				return
			}
			writeError(w, http.StatusInternalServerError, "internal_error", "could not update order")
			return
		}

		if trackingHub != nil && order.Status != expectedStatus {
			event := BuildTrackingEvent(r.Context(), "status", order, locationStore, dispatcher, nil)
			trackingHub.Publish(order.ID, event)
		}

		// Dispatch asynchronously via the background worker queue so the order HTTP request never blocks on dispatch.
		if dispatcher != nil && expectedStatus != orders.StatusReady && order.Status == orders.StatusReady {
			dispatcher.Enqueue(order.ID)
		}

		writeJSON(w, http.StatusOK, order)
	}
}

func setRestaurantLocation(dispatcher *dispatch.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request riderLocationRequest
		if err := decodeJSON(r, &request); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "request body is invalid")
			return
		}
		if request.Lat == nil || request.Lng == nil {
			writeError(w, http.StatusBadRequest, "validation_error", "lat and lng are required")
			return
		}
		point := riders.Point{Lat: *request.Lat, Lng: *request.Lng}
		if err := dispatch.ValidatePoint(point); err != nil {
			writeError(w, http.StatusBadRequest, "validation_error", "lat or lng is out of range")
			return
		}

		restaurantIDText := r.PathValue("id")
		restaurantID, err := strconv.ParseInt(restaurantIDText, 10, 64)
		if err != nil || restaurantID < 1 {
			writeError(w, http.StatusBadRequest, "invalid_request", "restaurant id is invalid")
			return
		}
		if principal, ok := PrincipalFromContext(r.Context()); ok && principal.Role == auth.RoleRestaurant {
			if !OwnsRestaurant(r, restaurantIDText) {
				writeError(w, http.StatusForbidden, "forbidden", "not allowed")
				return
			}
		}

		if err := dispatcher.SetRestaurantLocation(r.Context(), restaurantID, point); err != nil {
			slog.ErrorContext(r.Context(), "set restaurant location failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not update restaurant location")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"restaurant_id": restaurantID,
			"lat":           point.Lat,
			"lng":           point.Lng,
		})
	})
}

func dispatchOrder(repository orders.Repository, dispatcher *dispatch.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request dispatchOrderRequest
		if err := decodeOptionalJSON(r, &request); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		if request.RadiusKm != nil && (math.IsNaN(*request.RadiusKm) || math.IsInf(*request.RadiusKm, 0) || *request.RadiusKm <= 0) {
			writeError(w, http.StatusBadRequest, "validation_error", "radius_km must be positive")
			return
		}

		orderID := r.PathValue("id")
		order, err := repository.Get(r.Context(), orderID)
		if errors.Is(err, orders.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "order not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not load order")
			return
		}
		if principal, ok := PrincipalFromContext(r.Context()); ok && principal.Role == auth.RoleRestaurant {
			if order.RestaurantID != nil && *order.RestaurantID != principal.UserID {
				writeError(w, http.StatusForbidden, "forbidden", "not allowed")
				return
			}
		}

		var opts dispatch.DispatchOptions
		opts.ResetRound = request.ResetRound
		if request.RadiusKm != nil {
			opts.RadiusKm = *request.RadiusKm
		}

		offer, err := dispatcher.DispatchOrderWithOptions(r.Context(), orderID, opts)
		switch {
		case errors.Is(err, orders.ErrNotFound):
			writeError(w, http.StatusNotFound, "not_found", "order not found")
		case errors.Is(err, dispatch.ErrInvalidRadius):
			writeError(w, http.StatusBadRequest, "validation_error", err.Error())
		case errors.Is(err, dispatch.ErrMissingPickupLocation):
			writeError(w, http.StatusBadRequest, "validation_error", err.Error())
		case errors.Is(err, dispatch.ErrOrderNotReady):
			writeError(w, http.StatusConflict, "order_not_ready", err.Error())
		case errors.Is(err, dispatch.ErrOrderAlreadyAssigned):
			writeError(w, http.StatusConflict, "order_already_assigned", err.Error())
		case errors.Is(err, dispatch.ErrNoAvailableRiders):
			writeError(w, http.StatusConflict, "no_available_riders", err.Error())
		case err != nil:
			slog.ErrorContext(r.Context(), "dispatch order failed", "order_id", orderID, "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not dispatch order")
		default:
			writeJSON(w, http.StatusOK, offer)
		}
	}
}

func getOrderDispatch(dispatcher *dispatch.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		state, err := dispatcher.GetOrderDispatch(r.Context(), r.PathValue("id"))
		if errors.Is(err, orders.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "order not found")
			return
		}
		if err != nil {
			slog.ErrorContext(r.Context(), "get order dispatch failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not get order dispatch")
			return
		}
		if principal, ok := PrincipalFromContext(r.Context()); ok {
			allowed := principal.Role == auth.RoleAdmin
			if !allowed && principal.Role == auth.RoleRestaurant && (state.Order.RestaurantID == nil || *state.Order.RestaurantID == principal.UserID) {
				allowed = true
			}
			if !allowed && principal.Role == auth.RoleCustomer && (state.Order.CustomerID == nil || *state.Order.CustomerID == principal.UserID) {
				allowed = true
			}
			if !allowed && principal.Role == auth.RoleRider {
				if state.Order.RiderID != nil && *state.Order.RiderID == principal.UserID {
					allowed = true
				} else {
					for _, offer := range state.Offers {
						if offer.RiderID == principal.UserID {
							allowed = true
							break
						}
					}
				}
			}
			if !allowed {
				writeError(w, http.StatusForbidden, "forbidden", "not allowed")
				return
			}
		}
		writeJSON(w, http.StatusOK, state)
	}
}

type riderOfferView struct {
	OfferID     string               `json:"offer_id"`
	OrderID     string               `json:"order_id"`
	ID          int64                `json:"id"`
	Round       int                  `json:"round"`
	RiderID     int64                `json:"rider_id"`
	Status      dispatch.OfferStatus `json:"status"`
	DistanceKm  float64              `json:"distance_km"`
	OfferedAt   time.Time            `json:"offered_at"`
	ExpiresAt   time.Time            `json:"expires_at"`
	RespondedAt *time.Time           `json:"responded_at,omitempty"`
}

type riderOffersResponse struct {
	Offers []riderOfferView `json:"offers"`
}

func listRiderOffers(dispatcher *dispatch.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		riderIDText := r.PathValue("id")
		riderID, err := strconv.ParseInt(riderIDText, 10, 64)
		if err != nil || riderID < 1 {
			writeError(w, http.StatusBadRequest, "invalid_request", "rider id is invalid")
			return
		}
		if principal, ok := PrincipalFromContext(r.Context()); ok && principal.Role == auth.RoleRider {
			if !OwnsRider(r, riderIDText) {
				writeError(w, http.StatusForbidden, "forbidden", "not allowed")
				return
			}
		}

		statusParam := strings.TrimSpace(r.URL.Query().Get("status"))
		var filter *dispatch.OfferStatus
		switch strings.ToUpper(statusParam) {
		case "":
			pending := dispatch.OfferPending
			filter = &pending
		case "ALL":
			filter = nil
		case string(dispatch.OfferPending), string(dispatch.OfferAccepted), string(dispatch.OfferDeclined), string(dispatch.OfferExpired), string(dispatch.OfferCancelled):
			status := dispatch.OfferStatus(strings.ToUpper(statusParam))
			filter = &status
		default:
			writeError(w, http.StatusBadRequest, "validation_error", "invalid offer status filter")
			return
		}

		offers, err := dispatcher.ListRiderOffers(r.Context(), riderID, filter)
		if err != nil {
			slog.ErrorContext(r.Context(), "list rider offers failed", "rider_id", riderID, "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not list rider offers")
			return
		}
		views := make([]riderOfferView, 0, len(offers))
		for _, offer := range offers {
			views = append(views, riderOfferView{
				OfferID:     strconv.FormatInt(offer.ID, 10),
				OrderID:     offer.OrderID,
				ID:          offer.ID,
				Round:       offer.Round,
				RiderID:     offer.RiderID,
				Status:      offer.Status,
				DistanceKm:  offer.DistanceKm,
				OfferedAt:   offer.OfferedAt,
				ExpiresAt:   offer.ExpiresAt,
				RespondedAt: offer.RespondedAt,
			})
		}
		writeJSON(w, http.StatusOK, riderOffersResponse{Offers: views})
	}
}

func acceptRiderOffer(dispatcher *dispatch.Service, checkRiderPath bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		riderID, offerID, ok := parseRiderAndOfferIDs(w, r, checkRiderPath)
		if !ok {
			return
		}
		result, err := dispatcher.AcceptOffer(r.Context(), offerID, riderID)
		if err != nil {
			writeDispatchOfferError(w, r, "accept", offerID, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	}
}

func declineRiderOffer(dispatcher *dispatch.Service, checkRiderPath bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		riderID, offerID, ok := parseRiderAndOfferIDs(w, r, checkRiderPath)
		if !ok {
			return
		}
		result, err := dispatcher.DeclineOffer(r.Context(), offerID, riderID)
		if err != nil {
			writeDispatchOfferError(w, r, "decline", offerID, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	}
}

func parseRiderAndOfferIDs(w http.ResponseWriter, r *http.Request, checkRiderPath bool) (int64, int64, bool) {
	offerID, err := strconv.ParseInt(r.PathValue("offerId"), 10, 64)
	if err != nil || offerID < 1 {
		writeError(w, http.StatusBadRequest, "invalid_request", "offer id is invalid")
		return 0, 0, false
	}

	var riderID int64
	if checkRiderPath {
		riderIDText := r.PathValue("id")
		parsedRiderID, parseErr := strconv.ParseInt(riderIDText, 10, 64)
		if parseErr != nil || parsedRiderID < 1 {
			writeError(w, http.StatusBadRequest, "invalid_request", "rider id is invalid")
			return 0, 0, false
		}
		if _, ok := PrincipalFromContext(r.Context()); ok && !OwnsRider(r, riderIDText) {
			writeError(w, http.StatusForbidden, "forbidden", "not allowed")
			return 0, 0, false
		}
		riderID = parsedRiderID
	} else if principal, ok := PrincipalFromContext(r.Context()); ok {
		riderID = principal.UserID
	} else {
		writeError(w, http.StatusForbidden, "forbidden", "not allowed")
		return 0, 0, false
	}
	return riderID, offerID, true
}

func writeDispatchOfferError(w http.ResponseWriter, r *http.Request, action string, offerID int64, err error) {
	switch {
	case errors.Is(err, dispatch.ErrOfferNotFound), errors.Is(err, orders.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "dispatch offer not found")
	case errors.Is(err, dispatch.ErrForbiddenOffer):
		writeError(w, http.StatusForbidden, "forbidden", "not allowed")
	case errors.Is(err, dispatch.ErrOfferExpired):
		writeError(w, http.StatusConflict, "offer_expired", err.Error())
	case errors.Is(err, dispatch.ErrOfferNotPending):
		writeError(w, http.StatusConflict, "offer_not_pending", err.Error())
	case errors.Is(err, dispatch.ErrOrderAlreadyAssigned):
		writeError(w, http.StatusConflict, "order_already_assigned", err.Error())
	case errors.Is(err, dispatch.ErrOrderNotReady):
		writeError(w, http.StatusConflict, "order_not_ready", err.Error())
	case errors.Is(err, dispatch.ErrRiderCapacityExceeded):
		writeError(w, http.StatusConflict, "rider_capacity_exceeded", err.Error())
	default:
		slog.ErrorContext(r.Context(), action+" dispatch offer failed", "offer_id", offerID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "could not process dispatch offer")
	}
}

func validateOrderExtras(request orderRequest) error {
	if request.RestaurantID != nil && *request.RestaurantID < 1 {
		return errors.New("restaurant_id must be positive")
	}
	if request.Total != nil && *request.Total < 0 {
		return errors.New("total must be non-negative")
	}
	if (request.PickupLat == nil) != (request.PickupLng == nil) {
		return errors.New("pickup_lat and pickup_lng must be provided together")
	}
	if request.PickupLat != nil {
		if err := dispatch.ValidatePoint(riders.Point{Lat: *request.PickupLat, Lng: *request.PickupLng}); err != nil {
			return errors.New("pickup_lat or pickup_lng is out of range")
		}
	}
	if (request.DeliveryLat == nil) != (request.DeliveryLng == nil) {
		return errors.New("delivery_lat and delivery_lng must be provided together")
	}
	if request.DeliveryLat != nil {
		if err := dispatch.ValidatePoint(riders.Point{Lat: *request.DeliveryLat, Lng: *request.DeliveryLng}); err != nil {
			return errors.New("delivery_lat or delivery_lng is out of range")
		}
	}
	return nil
}

func trackOrder(
	repository orders.Repository,
	locationStore *riders.Store,
	dispatcher *dispatch.Service,
	trackingHub *tracking.Hub,
	heartbeatInterval time.Duration,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		order, err := repository.Get(r.Context(), r.PathValue("id"))
		if errors.Is(err, orders.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "order not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not get order")
			return
		}

		principal, ok := PrincipalFromContext(r.Context())
		if !ok || principal.Role != auth.RoleCustomer || order.CustomerID == nil || *order.CustomerID != principal.UserID {
			writeError(w, http.StatusForbidden, "forbidden", "not allowed")
			return
		}

		rc := http.NewResponseController(w)
		// Clear the server WriteTimeout deadline so the SSE stream stays open.
		_ = rc.SetWriteDeadline(time.Time{})

		events, unsubscribe := trackingHub.Subscribe(order.ID)
		defer unsubscribe()

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)

		var seq atomic.Int64
		if lastID := strings.TrimSpace(r.Header.Get("Last-Event-ID")); lastID != "" {
			if parsed, parseErr := strconv.ParseInt(lastID, 10, 64); parseErr == nil && parsed > 0 {
				seq.Store(parsed)
			}
		}

		initial := BuildTrackingEvent(r.Context(), "status", order, locationStore, dispatcher, nil)
		if !writeSSEEvent(w, rc, seq.Add(1), initial) {
			return
		}

		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-r.Context().Done():
				return
			case event, open := <-events:
				if !open {
					return
				}
				if !writeSSEEvent(w, rc, seq.Add(1), event) {
					return
				}
			case <-ticker.C:
				if _, err := io.WriteString(w, ": heartbeat\n\n"); err != nil {
					return
				}
				if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
					return
				}
			}
		}
	}
}

func writeSSEEvent(w http.ResponseWriter, rc *http.ResponseController, id int64, event tracking.Event) bool {
	payload, err := json.Marshal(event)
	if err != nil {
		return false
	}
	eventType := event.Type
	if eventType == "" {
		eventType = "status"
	}
	frame := "id: " + strconv.FormatInt(id, 10) + "\nevent: " + eventType + "\ndata: " + string(payload) + "\n\n"
	if _, err := io.WriteString(w, frame); err != nil {
		return false
	}
	if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return false
	}
	return true
}

func BuildTrackingEvent(
	ctx context.Context,
	eventType string,
	order orders.Order,
	locationStore *riders.Store,
	dispatcher *dispatch.Service,
	overrideRiderLoc *riders.Point,
) tracking.Event {
	var riderPt *riders.Point
	var location *tracking.Location

	if overrideRiderLoc != nil {
		pt := *overrideRiderLoc
		riderPt = &pt
		location = &tracking.Location{Lat: pt.Lat, Lng: pt.Lng}
	} else if order.RiderID != nil && locationStore != nil {
		if pt, found, err := locationStore.Get(ctx, *order.RiderID); err == nil && found {
			riderPt = &pt
			location = &tracking.Location{Lat: pt.Lat, Lng: pt.Lng}
		}
	}

	var restaurantPt *riders.Point
	if order.PickupLat != nil && order.PickupLng != nil {
		pt := riders.Point{Lat: *order.PickupLat, Lng: *order.PickupLng}
		restaurantPt = &pt
	} else if order.RestaurantID != nil && dispatcher != nil {
		if pt, found, err := dispatcher.GetRestaurantLocation(ctx, *order.RestaurantID); err == nil && found {
			restaurantPt = &pt
		}
	}

	var deliveryPt *riders.Point
	if order.DeliveryLat != nil && order.DeliveryLng != nil {
		pt := riders.Point{Lat: *order.DeliveryLat, Lng: *order.DeliveryLng}
		deliveryPt = &pt
	}

	eta, etaType := tracking.ComputeETA(order.Status, riderPt, restaurantPt, deliveryPt)
	return tracking.Event{
		Type:     eventType,
		OrderID:  order.ID,
		Status:   order.Status,
		RiderID:  order.RiderID,
		Location: location,
		ETA:      eta,
		ETAType:  etaType,
	}
}

const maxWebhookTimestampSkew = 5 * time.Minute

type paymentWebhookRequest struct {
	ID   string             `json:"id"`
	Type string             `json:"type"`
	Data paymentWebhookData `json:"data"`
}

type paymentWebhookData struct {
	OrderID string `json:"order_id"`
	Amount  *int   `json:"amount"`
}

func handlePaymentWebhook(processor orders.PaymentProcessor, secret string, nowFn func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if secret == "" {
			writeError(w, http.StatusUnauthorized, "invalid_signature", "webhook signature verification failed")
			return
		}

		rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxOrderRequestBytes))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "could not read request body")
			return
		}

		now := time.Now().UTC()
		if nowFn != nil {
			now = nowFn().UTC()
		}

		sigValues := r.Header.Values("X-Signature")
		if len(sigValues) != 1 || !verifyWebhookSignature(sigValues[0], rawBody, secret, now) {
			writeError(w, http.StatusUnauthorized, "invalid_signature", "invalid or expired webhook signature")
			return
		}

		var payload paymentWebhookRequest
		decoder := json.NewDecoder(bytes.NewReader(rawBody))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&payload); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "request body is invalid")
			return
		}
		var extra any
		if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, "invalid_request", "request body must contain one JSON value")
			return
		}

		eventID := strings.TrimSpace(payload.ID)
		eventType := strings.TrimSpace(payload.Type)
		orderID := strings.TrimSpace(payload.Data.OrderID)
		if eventID == "" || eventType != "payment.succeeded" || orderID == "" || payload.Data.Amount == nil || *payload.Data.Amount < 0 {
			writeError(w, http.StatusBadRequest, "validation_error", "invalid payment webhook payload")
			return
		}

		result, err := processor.ProcessPaymentWebhook(r.Context(), orders.PaymentEvent{
			ID:        eventID,
			EventType: eventType,
			OrderID:   orderID,
			Amount:    *payload.Data.Amount,
		})
		switch {
		case errors.Is(err, orders.ErrNotFound):
			writeError(w, http.StatusNotFound, "not_found", "order not found")
		case errors.Is(err, orders.ErrPaymentAmountMismatch):
			writeError(w, http.StatusBadRequest, "amount_mismatch", "payment amount does not match order total")
		case errors.Is(err, orders.ErrInvalidPaymentEvent):
			writeError(w, http.StatusBadRequest, "validation_error", "invalid payment webhook payload")
		case err != nil:
			slog.ErrorContext(r.Context(), "process payment webhook failed", "event_id", eventID, "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not process payment webhook")
		default:
			writeJSON(w, http.StatusOK, result)
		}
	}
}

func verifyWebhookSignature(header string, rawBody []byte, secret string, now time.Time) bool {
	parts := strings.Split(header, ",")
	if len(parts) != 2 {
		return false
	}
	var tStr, v1Str string
	var seenT, seenV1 bool
	for _, part := range parts {
		key, val, ok := strings.Cut(part, "=")
		if !ok || key == "" || val == "" {
			return false
		}
		switch key {
		case "t":
			if seenT {
				return false
			}
			seenT = true
			tStr = val
		case "v1":
			if seenV1 {
				return false
			}
			seenV1 = true
			v1Str = val
		default:
			return false
		}
	}
	if !seenT || !seenV1 || !isASCIIPositiveDigits(tStr) {
		return false
	}
	tsSeconds, err := strconv.ParseInt(tStr, 10, 64)
	if err != nil || tsSeconds <= 0 {
		return false
	}
	diff := now.Sub(time.Unix(tsSeconds, 0).UTC())
	if diff < 0 {
		diff = -diff
	}
	if diff > maxWebhookTimestampSkew {
		return false
	}

	if len(v1Str) != sha256.Size*2 || !isLowerHex(v1Str) {
		return false
	}
	sigBytes, err := hex.DecodeString(v1Str)
	if err != nil || len(sigBytes) != sha256.Size {
		return false
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(tStr))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	return hmac.Equal(sigBytes, mac.Sum(nil))
}

func isASCIIPositiveDigits(value string) bool {
	if value == "" {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
	}
	return true
}

func isLowerHex(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func decodeOptionalJSON(r *http.Request, target any) error {
	if r.Body == nil || r.ContentLength == 0 {
		return nil
	}
	decoder := json.NewDecoder(http.MaxBytesReader(nil, r.Body, maxOrderRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("request body must contain one JSON value")
		}
		return err
	}
	return nil
}

func deleteOrder(repository orders.Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if principal, ok := PrincipalFromContext(r.Context()); ok && principal.Role != auth.RoleAdmin {
			writeError(w, http.StatusForbidden, "forbidden", "admin role required to delete orders")
			return
		}
		if err := repository.Delete(r.Context(), r.PathValue("id")); errors.Is(err, orders.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "order not found")
			return
		} else if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not delete order")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func decodeOrderRequest(r *http.Request) (orderRequest, error) {
	var request orderRequest
	if err := decodeJSON(r, &request); err != nil {
		return orderRequest{}, err
	}
	return request, nil
}

func decodeJSON(r *http.Request, target any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(nil, r.Body, maxOrderRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("request body must contain one JSON value")
		}
		return err
	}
	return nil
}

func firstCustomer(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("encode JSON response: %v", err)
	}
}

type errorResponse struct {
	Error errorDetails `json:"error"`
}

type errorDetails struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, status int, code string, message string) {
	writeJSON(w, status, errorResponse{
		Error: errorDetails{Code: code, Message: message},
	})
}

type supportAskRequest struct {
	OrderID  string `json:"order_id"`
	Question string `json:"question"`
}

func askSupport(repository orders.Repository, supportService *support.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request supportAskRequest
		if err := decodeJSON(r, &request); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "request body is invalid")
			return
		}
		orderID := strings.TrimSpace(request.OrderID)
		question := strings.TrimSpace(request.Question)
		if orderID == "" || question == "" {
			writeError(w, http.StatusBadRequest, "validation_error", "order_id and question are required")
			return
		}
		if utf8.RuneCountInString(question) > support.MaxQuestionLength {
			writeError(w, http.StatusBadRequest, "validation_error", "question exceeds maximum length of 500 characters")
			return
		}

		order, err := repository.Get(r.Context(), orderID)
		if errors.Is(err, orders.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "order not found")
			return
		}
		if err != nil {
			slog.ErrorContext(r.Context(), "load order for support failed", "order_id", orderID, "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not load order")
			return
		}

		principal, ok := PrincipalFromContext(r.Context())
		if !ok || order.CustomerID == nil || *order.CustomerID != principal.UserID {
			writeError(w, http.StatusForbidden, "forbidden", "not allowed")
			return
		}

		resp := supportService.Ask(r.Context(), order, question)
		writeJSON(w, http.StatusOK, resp)
	}
}

func listOrderDelays(repository orders.Repository, supportService *support.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var activeOrders []orders.Order
		var err error
		if query, ok := repository.(orders.ActiveOrdersQuery); ok {
			activeOrders, err = query.ListActiveOrders(r.Context(), orders.MaxPageSize)
		} else {
			var all []orders.Order
			all, err = repository.List(r.Context(), 0, orders.MaxPageSize)
			if err == nil {
				for _, order := range all {
					if order.Status != orders.StatusDelivered && order.Status != orders.StatusCancelled {
						activeOrders = append(activeOrders, order)
					}
				}
			}
		}
		if err != nil {
			slog.ErrorContext(r.Context(), "list active orders for delays failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "could not list order delays")
			return
		}
		writeJSON(w, http.StatusOK, supportService.ListDelays(r.Context(), activeOrders))
	}
}
