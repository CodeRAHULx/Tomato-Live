package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
)

const maxOrderRequestBytes = 1 << 20
const defaultOrderPageSize = 50

func NewHandler(repository orders.Repository) http.Handler {
	return NewHandlerWithReadiness(repository, nil)
}

func NewHandlerWithReadiness(repository orders.Repository, readinessCheck func(context.Context) error) http.Handler {
	return newHandler(repository, nil, false, readinessCheck)
}

func NewHandlerWithAuth(repository orders.Repository, authService *auth.Service, readinessCheck func(context.Context) error) http.Handler {
	if authService == nil {
		panic("auth service is required")
	}
	return newHandler(repository, authService, false, readinessCheck)
}

func NewHandlerWithEval(repository orders.Repository, authService *auth.Service, enableEval bool, readinessCheck func(context.Context) error) http.Handler {
	if authService == nil {
		panic("auth service is required")
	}
	return newHandler(repository, authService, enableEval, readinessCheck)
}

func newHandler(repository orders.Repository, authService *auth.Service, enableEval bool, readinessCheck func(context.Context) error) http.Handler {
	if repository == nil {
		panic("orders repository is required")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health)
	mux.HandleFunc("/healthz", methodNotAllowed)
	mux.HandleFunc("GET /readyz", ready(readinessCheck))
	mux.HandleFunc("/readyz", methodNotAllowed)
	if authService != nil {
		registerAuthRoutes(mux, authService)
	}
	if enableEval {
		mux.HandleFunc("POST /api/eval/actors", createEvalActors(authService))
		mux.HandleFunc("/api/eval/actors", methodNotAllowed)
	}
	registerOrderRoutes(mux, "/orders", repository, authService)
	registerOrderRoutes(mux, "/api/orders", repository, authService)
	mux.HandleFunc("/", notFound)
	return requestLogging(mux)
}

func registerAuthRoutes(mux *http.ServeMux, service *auth.Service) {
	mux.HandleFunc("POST /api/auth/register", registerUser(service))
	mux.HandleFunc("/api/auth/register", methodNotAllowed)
	mux.HandleFunc("POST /api/auth/login", loginUser(service))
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

func registerOrderRoutes(mux *http.ServeMux, path string, repository orders.Repository, authService *auth.Service) {
	mux.Handle("POST "+path, protectedHandler(authService, createOrder(repository)))
	mux.Handle(path, protectedMethodHandler(authService))
	mux.Handle("GET "+path, protectedHandler(authService, listOrders(repository)))
	mux.Handle("GET "+path+"/{id}", protectedHandler(authService, getOrder(repository)))
	mux.Handle("PUT "+path+"/{id}", protectedHandler(authService, updateOrder(repository)))
	mux.Handle("PATCH "+path+"/{id}", protectedHandler(authService, updateOrder(repository)))
	mux.Handle("DELETE "+path+"/{id}", protectedHandler(authService, deleteOrder(repository)))
	mux.Handle(path+"/{id}", protectedMethodHandler(authService))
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

type orderRequest struct {
	Customer     string        `json:"customer"`
	CustomerName string        `json:"customer_name"`
	Status       orders.Status `json:"status"`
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

func createEvalActors(service *auth.Service) http.HandlerFunc {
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

		// TODO: Use request.Near in the location module for rider and restaurant locations.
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

func writeEvalInternalError(w http.ResponseWriter, r *http.Request, operation string, err error) {
	slog.ErrorContext(r.Context(), operation+" failed", "error", err)
	writeError(w, http.StatusInternalServerError, "internal_error", "could not create evaluation actors")
}
func createOrder(repository orders.Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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

		order, _, err := repository.CreateIdempotent(r.Context(), r.Header.Get("Idempotency-Key"), orders.Order{
			Customer:     customer,
			CustomerName: customer,
			Status:       orders.StatusPlaced,
		})
		if errors.Is(err, orders.ErrInvalidIdempotencyKey) {
			writeError(w, http.StatusBadRequest, "validation_error", "a valid Idempotency-Key header is required")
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

		result, err := repository.List(r.Context(), afterID, limit)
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
		writeJSON(w, http.StatusOK, order)
	}
}

func updateOrder(repository orders.Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		request, err := decodeOrderRequest(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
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
		if customer := firstCustomer(request.Customer, request.CustomerName); customer != "" {
			order.Customer = customer
			order.CustomerName = customer
		}
		if request.Status != "" {
			next, transitionErr := order.Status.Transition(request.Status)
			if errors.Is(transitionErr, orders.ErrUnknownStatus) {
				writeError(w, http.StatusBadRequest, "validation_error", transitionErr.Error())
				return
			}
			if errors.Is(transitionErr, orders.ErrInvalidTransition) {
				writeError(w, http.StatusConflict, "invalid_transition", transitionErr.Error())
				return
			}
			order.Status = next
		}

		order, err = repository.Update(r.Context(), order, expectedStatus)
		if err != nil {
			if errors.Is(err, orders.ErrOrderConflict) {
				writeError(w, http.StatusConflict, "order_conflict", "order was modified by another request")
				return
			}
			writeError(w, http.StatusInternalServerError, "internal_error", "could not update order")
			return
		}
		writeJSON(w, http.StatusOK, order)
	}
}

func deleteOrder(repository orders.Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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
