package httpapi

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/dispatch"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
	"github.com/CodeRAHULx/Tomato-Live/internal/support"
	"github.com/CodeRAHULx/Tomato-Live/internal/tracking"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestHealth(t *testing.T) {
	response := httptest.NewRecorder()
	testHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	if contentType := response.Header().Get("Content-Type"); !strings.HasPrefix(contentType, "application/json") {
		t.Fatalf("content type = %q, want application/json", contentType)
	}
	if body := strings.TrimSpace(response.Body.String()); body != `{"status":"ok"}` {
		t.Fatalf("body = %q, want %q", body, `{"status":"ok"}`)
	}
}

func TestReadiness(t *testing.T) {
	tests := []struct {
		name       string
		check      func(context.Context) error
		wantStatus int
	}{
		{"ready", func(context.Context) error { return nil }, http.StatusOK},
		{"dependency unavailable", func(context.Context) error { return errors.New("database unavailable") }, http.StatusServiceUnavailable},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			NewHandlerWithReadiness(orders.NewInMemoryRepository(), test.check).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			if response.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d", response.Code, test.wantStatus)
			}
		})
	}
}

func TestRequestLoggingRecoversPanics(t *testing.T) {
	handler := requestLogging(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("unexpected")
	}))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/panic", nil))

	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusInternalServerError)
	}
	if !strings.Contains(response.Body.String(), `"code":"internal_error"`) {
		t.Fatalf("body = %q, want generic internal error", response.Body.String())
	}
	if strings.Contains(response.Body.String(), "unexpected") {
		t.Fatalf("body exposed panic details: %q", response.Body.String())
	}
}

func TestListOrdersPagination(t *testing.T) {
	handler := testHandler()
	for index, customer := range []string{"Alice", "Bob", "Carol"} {
		response := postOrder(handler, "/orders", "page-"+customer, `{"customer":"`+customer+`"}`)
		if response.Code != http.StatusCreated {
			t.Fatalf("create order %d status = %d, want %d", index, response.Code, http.StatusCreated)
		}
	}

	firstPage := httptest.NewRecorder()
	handler.ServeHTTP(firstPage, httptest.NewRequest(http.MethodGet, "/orders?limit=2", nil))
	if firstPage.Code != http.StatusOK {
		t.Fatalf("first page status = %d, want %d", firstPage.Code, http.StatusOK)
	}
	if got := strings.Count(firstPage.Body.String(), `"id":`); got != 2 {
		t.Fatalf("first page item count = %d, want 2", got)
	}
	if cursor := firstPage.Header().Get("X-Next-Cursor"); cursor != "2" {
		t.Fatalf("next cursor = %q, want %q", cursor, "2")
	}

	secondPage := httptest.NewRecorder()
	handler.ServeHTTP(secondPage, httptest.NewRequest(http.MethodGet, "/orders?limit=2&after_id=2", nil))
	if got := strings.Count(secondPage.Body.String(), `"id":`); got != 1 {
		t.Fatalf("second page item count = %d, want 1", got)
	}
	if cursor := secondPage.Header().Get("X-Next-Cursor"); cursor != "" {
		t.Fatalf("unexpected next cursor = %q", cursor)
	}
}

func TestNotFoundUsesJSONError(t *testing.T) {
	response := httptest.NewRecorder()
	testHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/missing", nil))

	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNotFound)
	}
	if contentType := response.Header().Get("Content-Type"); !strings.HasPrefix(contentType, "application/json") {
		t.Fatalf("content type = %q, want application/json", contentType)
	}
	if body := strings.TrimSpace(response.Body.String()); body != `{"error":{"code":"not_found","message":"route not found"}}` {
		t.Fatalf("body = %q, want JSON not-found error", body)
	}
}

func TestMethodNotAllowedUsesJSONError(t *testing.T) {
	response := httptest.NewRecorder()
	testHandler().ServeHTTP(response, httptest.NewRequest(http.MethodPut, "/orders", nil))

	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusMethodNotAllowed)
	}
	if body := strings.TrimSpace(response.Body.String()); body != `{"error":{"code":"method_not_allowed","message":"method not allowed"}}` {
		t.Fatalf("body = %q, want JSON method-not-allowed error", body)
	}
}

func TestInternalErrorsUseSafeStandardEnvelope(t *testing.T) {
	handler := NewHandler(failingCreateRepository{
		Repository: orders.NewInMemoryRepository(),
	})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, newCreateOrderRequest("/orders", "test-key", `{"customer":"Alice"}`))

	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusInternalServerError)
	}
	if body := strings.TrimSpace(response.Body.String()); body != `{"error":{"code":"internal_error","message":"could not create order"}}` {
		t.Fatalf("body = %q, want generic JSON internal error", body)
	}
	if strings.Contains(response.Body.String(), "internal diagnostic detail") {
		t.Fatalf("response leaked internal error details: %q", response.Body.String())
	}
}

func TestAuthRegisterAndLoginEndpoints(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	service, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}
	handler := NewHandlerWithAuth(orders.NewInMemoryRepository(), service, nil)
	email := randomHTTPTestString(t, 12) + "@restaurant.example"
	password := randomHTTPTestString(t, 24)

	registerBody, err := json.Marshal(authRegisterRequest{
		Email:    email,
		Password: password,
		Role:     string(auth.RoleRestaurant),
	})
	if err != nil {
		t.Fatalf("encode registration request: %v", err)
	}
	register := httptest.NewRecorder()
	handler.ServeHTTP(register, httptest.NewRequest(http.MethodPost, "/api/auth/register", strings.NewReader(string(registerBody))))
	if register.Code != http.StatusCreated {
		t.Fatalf("register status = %d, want %d; body = %q", register.Code, http.StatusCreated, register.Body.String())
	}
	if strings.Contains(register.Body.String(), "password_hash") || strings.Contains(register.Body.String(), password) {
		t.Fatalf("registration response exposed sensitive data: %q", register.Body.String())
	}

	duplicate := httptest.NewRecorder()
	handler.ServeHTTP(duplicate, httptest.NewRequest(http.MethodPost, "/api/auth/register", strings.NewReader(string(registerBody))))
	if duplicate.Code != http.StatusConflict {
		t.Fatalf("duplicate registration status = %d, want %d", duplicate.Code, http.StatusConflict)
	}

	adminBody, err := json.Marshal(authRegisterRequest{
		Email:    randomHTTPTestString(t, 12) + "@example.test",
		Password: password,
		Role:     string(auth.RoleAdmin),
	})
	if err != nil {
		t.Fatalf("encode admin registration: %v", err)
	}
	adminRegister := httptest.NewRecorder()
	handler.ServeHTTP(adminRegister, httptest.NewRequest(http.MethodPost, "/api/auth/register", strings.NewReader(string(adminBody))))
	if adminRegister.Code != http.StatusForbidden {
		t.Fatalf("admin registration status = %d, want %d", adminRegister.Code, http.StatusForbidden)
	}

	loginBody, err := json.Marshal(authLoginRequest{Email: email, Password: password})
	if err != nil {
		t.Fatalf("encode login request: %v", err)
	}
	login := httptest.NewRecorder()
	handler.ServeHTTP(login, httptest.NewRequest(http.MethodPost, "/api/auth/login", strings.NewReader(string(loginBody))))
	if login.Code != http.StatusOK {
		t.Fatalf("login status = %d, want %d; body = %q", login.Code, http.StatusOK, login.Body.String())
	}

	wrongPasswordBody, err := json.Marshal(authLoginRequest{
		Email:    email,
		Password: randomHTTPTestString(t, 24),
	})
	if err != nil {
		t.Fatalf("encode wrong-password request: %v", err)
	}
	wrongPassword := httptest.NewRecorder()
	handler.ServeHTTP(wrongPassword, httptest.NewRequest(http.MethodPost, "/api/auth/login", strings.NewReader(string(wrongPasswordBody))))

	unknownBody, err := json.Marshal(authLoginRequest{
		Email:    randomHTTPTestString(t, 12) + "@example.test",
		Password: password,
	})
	if err != nil {
		t.Fatalf("encode unknown-email request: %v", err)
	}
	unknownEmail := httptest.NewRecorder()
	handler.ServeHTTP(unknownEmail, httptest.NewRequest(http.MethodPost, "/api/auth/login", strings.NewReader(string(unknownBody))))
	if wrongPassword.Code != http.StatusUnauthorized || unknownEmail.Code != http.StatusUnauthorized {
		t.Fatalf("login failure statuses = %d/%d, want %d/%d", wrongPassword.Code, unknownEmail.Code, http.StatusUnauthorized, http.StatusUnauthorized)
	}
	if wrongPassword.Body.String() != unknownEmail.Body.String() {
		t.Fatalf("login failures differ: wrong password=%q unknown email=%q", wrongPassword.Body.String(), unknownEmail.Body.String())
	}
}

func TestEvalActorsEnabledDisabledAndValidation(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	service, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}
	orderRepository := orders.NewInMemoryRepository()
	redisServer := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	t.Cleanup(func() { _ = redisClient.Close() })
	locationStore := riders.NewStore(redisClient)

	disabled := NewHandlerWithEval(orderRepository, service, false, nil, locationStore)
	disabledResponse := httptest.NewRecorder()
	disabled.ServeHTTP(disabledResponse, httptest.NewRequest(
		http.MethodPost,
		"/api/eval/actors",
		strings.NewReader(`{"riders":1,"restaurants":1,"customers":1,"near":{"lat":0,"lng":0},"rider_capacity":2}`),
	))
	if disabledResponse.Code != http.StatusNotFound {
		t.Fatalf("disabled eval status = %d, want %d", disabledResponse.Code, http.StatusNotFound)
	}

	enabled := NewHandlerWithEval(orderRepository, service, true, nil, locationStore)
	response := httptest.NewRecorder()
	enabled.ServeHTTP(response, httptest.NewRequest(
		http.MethodPost,
		"/api/eval/actors",
		strings.NewReader(`{"riders":2,"restaurants":2,"customers":2,"near":{"lat":12.34,"lng":56.78},"rider_capacity":4}`),
	))
	if response.Code != http.StatusOK {
		t.Fatalf("enabled eval status = %d, want %d; body = %q", response.Code, http.StatusOK, response.Body.String())
	}

	var actors evalActorsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &actors); err != nil {
		t.Fatalf("decode eval response: %v", err)
	}
	if len(actors.Riders) != 2 || len(actors.Restaurants) != 2 || len(actors.Customers) != 2 {
		t.Fatalf("eval actor counts = %d/%d/%d, want 2/2/2", len(actors.Riders), len(actors.Restaurants), len(actors.Customers))
	}
	initialNear, err := locationStore.Nearest(context.Background(), riders.Point{Lat: 12.34, Lng: 56.78}, 1, 10)
	if err != nil {
		t.Fatalf("nearest eval riders: %v", err)
	}
	if len(initialNear) != 2 {
		t.Fatalf("near eval rider count = %d, want 2", len(initialNear))
	}
	for _, rider := range actors.Riders {
		claims, err := service.ParseToken(rider.Token)
		if err != nil || claims.Role != auth.RoleRider || rider.Capacity != 4 || rider.ID < 1 {
			t.Fatalf("invalid rider response: %+v, claims=(%+v, %v)", rider, claims, err)
		}
	}
	for _, restaurant := range actors.Restaurants {
		claims, err := service.ParseToken(restaurant.Token)
		if err != nil || claims.Role != auth.RoleRestaurant || restaurant.ID < 1 {
			t.Fatalf("invalid restaurant response: %+v, claims=(%+v, %v)", restaurant, claims, err)
		}
	}
	for _, customer := range actors.Customers {
		claims, err := service.ParseToken(customer.Token)
		if err != nil || claims.Role != auth.RoleCustomer || customer.ID < 1 {
			t.Fatalf("invalid customer response: %+v, claims=(%+v, %v)", customer, claims, err)
		}
	}

	tooMany := httptest.NewRecorder()
	enabled.ServeHTTP(tooMany, httptest.NewRequest(
		http.MethodPost,
		"/api/eval/actors",
		strings.NewReader(`{"riders":501,"restaurants":0,"customers":0,"near":{"lat":0,"lng":0},"rider_capacity":2}`),
	))
	if tooMany.Code != http.StatusBadRequest {
		t.Fatalf("too-many actors status = %d, want %d", tooMany.Code, http.StatusBadRequest)
	}

	unknownField := httptest.NewRecorder()
	enabled.ServeHTTP(unknownField, httptest.NewRequest(
		http.MethodPost,
		"/api/eval/actors",
		strings.NewReader(`{"riders":0,"restaurants":0,"customers":0,"near":{"lat":0,"lng":0},"rider_capacity":2,"unexpected":true}`),
	))
	if unknownField.Code != http.StatusBadRequest {
		t.Fatalf("unknown-field eval status = %d, want %d", unknownField.Code, http.StatusBadRequest)
	}
}

func TestRiderLocationEndpoint(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	service, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}

	riderPassword := randomHTTPTestString(t, 24)
	rider, err := service.RegisterRider(context.Background(), "rider-location@example.test", riderPassword, 2)
	if err != nil {
		t.Fatalf("register rider: %v", err)
	}
	riderToken, err := service.Login(context.Background(), rider.Email, riderPassword)
	if err != nil {
		t.Fatalf("login rider: %v", err)
	}

	customerPassword := randomHTTPTestString(t, 24)
	_, err = service.Register(context.Background(), "customer-location@example.test", customerPassword, string(auth.RoleCustomer))
	if err != nil {
		t.Fatalf("register customer: %v", err)
	}
	customerToken, err := service.Login(context.Background(), "customer-location@example.test", customerPassword)
	if err != nil {
		t.Fatalf("login customer: %v", err)
	}

	redisServer := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	t.Cleanup(func() { _ = redisClient.Close() })
	locationStore := riders.NewStore(redisClient)

	handler := NewHandlerWithEval(orders.NewInMemoryRepository(), service, false, nil, locationStore)
	path := "/api/riders/" + strconv.FormatInt(rider.ID, 10) + "/location"

	missingToken := httptest.NewRecorder()
	handler.ServeHTTP(missingToken, httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"lat":12.9716,"lng":77.5946}`)))
	if missingToken.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want %d", missingToken.Code, http.StatusUnauthorized)
	}

	customerRequest := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"lat":12.9716,"lng":77.5946}`))
	customerRequest.Header.Set("Authorization", "Bearer "+customerToken)
	customerResponse := httptest.NewRecorder()
	handler.ServeHTTP(customerResponse, customerRequest)
	if customerResponse.Code != http.StatusForbidden {
		t.Fatalf("customer role status = %d, want %d", customerResponse.Code, http.StatusForbidden)
	}

	otherRequest := httptest.NewRequest(http.MethodPost, "/api/riders/999999/location", strings.NewReader(`{"lat":12.9716,"lng":77.5946}`))
	otherRequest.Header.Set("Authorization", "Bearer "+riderToken)
	otherResponse := httptest.NewRecorder()
	handler.ServeHTTP(otherResponse, otherRequest)
	if otherResponse.Code != http.StatusForbidden {
		t.Fatalf("another rider status = %d, want %d", otherResponse.Code, http.StatusForbidden)
	}

	validRequest := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"lat":12.9716,"lng":77.5946}`))
	validRequest.Header.Set("Authorization", "Bearer "+riderToken)
	validResponse := httptest.NewRecorder()
	handler.ServeHTTP(validResponse, validRequest)
	if validResponse.Code != http.StatusOK {
		t.Fatalf("valid ping status = %d, want %d; body = %q", validResponse.Code, http.StatusOK, validResponse.Body.String())
	}

	invalidRequest := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"lat":91,"lng":77.5946}`))
	invalidRequest.Header.Set("Authorization", "Bearer "+riderToken)
	invalidResponse := httptest.NewRecorder()
	handler.ServeHTTP(invalidResponse, invalidRequest)
	if invalidResponse.Code != http.StatusBadRequest {
		t.Fatalf("invalid coordinates status = %d, want %d", invalidResponse.Code, http.StatusBadRequest)
	}

	missingCoordinate := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"lat":12.9716}`))
	missingCoordinate.Header.Set("Authorization", "Bearer "+riderToken)
	missingCoordinateResponse := httptest.NewRecorder()
	handler.ServeHTTP(missingCoordinateResponse, missingCoordinate)
	if missingCoordinateResponse.Code != http.StatusBadRequest {
		t.Fatalf("missing lng status = %d, want %d", missingCoordinateResponse.Code, http.StatusBadRequest)
	}
}

func TestRequireAuthAndRole(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	service, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}

	customerPassword := randomHTTPTestString(t, 24)
	_, err = service.Register(context.Background(), "customer2@example.test", customerPassword, string(auth.RoleCustomer))
	if err != nil {
		t.Fatalf("register customer token principal: %v", err)
	}
	customerToken, err := service.Login(context.Background(), "customer2@example.test", customerPassword)
	if err != nil {
		t.Fatalf("login customer: %v", err)
	}

	riderPassword := randomHTTPTestString(t, 24)
	rider, err := service.Register(context.Background(), "rider2@example.test", riderPassword, string(auth.RoleRider))
	if err != nil {
		t.Fatalf("register rider token principal: %v", err)
	}
	riderToken, err := service.Login(context.Background(), "rider2@example.test", riderPassword)
	if err != nil {
		t.Fatalf("login rider: %v", err)
	}

	protected := RequireAuth(service)(RequireRole(auth.RoleAdmin)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))

	missing := httptest.NewRecorder()
	protected.ServeHTTP(missing, httptest.NewRequest(http.MethodGet, "/api/admin", nil))
	if missing.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want %d", missing.Code, http.StatusUnauthorized)
	}

	invalid := httptest.NewRecorder()
	invalidRequest := httptest.NewRequest(http.MethodGet, "/api/admin", nil)
	invalidRequest.Header.Set("Authorization", "Bearer definitely.invalid")
	protected.ServeHTTP(invalid, invalidRequest)
	if invalid.Code != http.StatusUnauthorized {
		t.Fatalf("invalid token status = %d, want %d", invalid.Code, http.StatusUnauthorized)
	}

	wrongRole := httptest.NewRecorder()
	wrongRoleRequest := httptest.NewRequest(http.MethodGet, "/api/admin", nil)
	wrongRoleRequest.Header.Set("Authorization", "Bearer "+customerToken)
	protected.ServeHTTP(wrongRole, wrongRoleRequest)
	if wrongRole.Code != http.StatusForbidden {
		t.Fatalf("wrong role status = %d, want %d", wrongRole.Code, http.StatusForbidden)
	}

	ownership := RequireAuth(service)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		riderID := strings.TrimPrefix(r.URL.Path, "/api/riders/")
		if !OwnsRider(r, riderID) {
			writeError(w, http.StatusForbidden, "forbidden", "not allowed")
			return
		}
		w.WriteHeader(http.StatusOK)
	}))

	riderRequest := httptest.NewRequest(http.MethodGet, "/api/riders/"+strconv.FormatInt(rider.ID, 10), nil)
	riderRequest.Header.Set("Authorization", "Bearer "+riderToken)
	riderResponse := httptest.NewRecorder()
	ownership.ServeHTTP(riderResponse, riderRequest)
	if riderResponse.Code != http.StatusOK {
		t.Fatalf("own rider status = %d, want %d", riderResponse.Code, http.StatusOK)
	}

	otherRiderRequest := httptest.NewRequest(http.MethodGet, "/api/riders/999999", nil)
	otherRiderRequest.Header.Set("Authorization", "Bearer "+riderToken)
	otherRiderResponse := httptest.NewRecorder()
	ownership.ServeHTTP(otherRiderResponse, otherRiderRequest)
	if otherRiderResponse.Code != http.StatusForbidden {
		t.Fatalf("another rider status = %d, want %d", otherRiderResponse.Code, http.StatusForbidden)
	}

	protectedOrders := NewHandlerWithAuth(orders.NewInMemoryRepository(), service, nil)
	noToken := httptest.NewRecorder()
	protectedOrders.ServeHTTP(noToken, httptest.NewRequest(http.MethodGet, "/api/orders", nil))
	if noToken.Code != http.StatusUnauthorized {
		t.Fatalf("protected order route status = %d, want %d", noToken.Code, http.StatusUnauthorized)
	}
}

func TestOrderCRUD(t *testing.T) {
	repo := orders.NewInMemoryRepository()
	handler := NewHandler(repo)

	create := postOrder(handler, "/orders", "crud-order", `{"customer":"Alice"}`)
	if create.Code != http.StatusCreated {
		t.Fatalf("create status = %d, want %d", create.Code, http.StatusCreated)
	}
	if !strings.Contains(create.Body.String(), `"id":"1"`) {
		t.Fatalf("create body = %q, want order id", create.Body.String())
	}

	get := httptest.NewRecorder()
	handler.ServeHTTP(get, httptest.NewRequest(http.MethodGet, "/orders/1", nil))
	if get.Code != http.StatusOK {
		t.Fatalf("get status = %d, want %d", get.Code, http.StatusOK)
	}

	// A status-only endpoint requires an authenticated principal. The legacy
	// PATCH and PUT methods use the same guarded handler.
	for _, method := range []string{http.MethodPost, http.MethodPatch, http.MethodPut} {
		path := "/orders/1"
		if method == http.MethodPost {
			path += "/status"
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(method, path, strings.NewReader(`{"status":"ACCEPTED"}`)))
		if response.Code != http.StatusUnauthorized {
			t.Fatalf("%s status update status = %d, want %d; body=%q", method, response.Code, http.StatusUnauthorized, response.Body.String())
		}
	}
	legacyFields := httptest.NewRecorder()
	handler.ServeHTTP(legacyFields, httptest.NewRequest(http.MethodPatch, "/orders/1", strings.NewReader(`{"customer":"Bob","status":"ACCEPTED"}`)))
	if legacyFields.Code != http.StatusBadRequest {
		t.Fatalf("legacy field update status = %d, want %d", legacyFields.Code, http.StatusBadRequest)
	}

	remove := httptest.NewRecorder()
	handler.ServeHTTP(remove, httptest.NewRequest(http.MethodDelete, "/orders/1", nil))
	if remove.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d, want %d", remove.Code, http.StatusNoContent)
	}

	missing := httptest.NewRecorder()
	handler.ServeHTTP(missing, httptest.NewRequest(http.MethodGet, "/orders/1", nil))
	if missing.Code != http.StatusNotFound {
		t.Fatalf("missing status = %d, want %d", missing.Code, http.StatusNotFound)
	}
}

func TestOrderTransitionConflict(t *testing.T) {
	handler := testHandler()

	create := postOrder(handler, "/orders", "transition-order", `{"customer":"Alice"}`)
	if create.Code != http.StatusCreated {
		t.Fatalf("create status = %d, want %d", create.Code, http.StatusCreated)
	}

	request := httptest.NewRequest(http.MethodPost, "/orders/1/status", strings.NewReader(`{"status":"DELIVERED"}`))
	request = request.WithContext(context.WithValue(request.Context(), principalContextKey{}, Principal{UserID: 22, Role: auth.RoleRider}))
	update := httptest.NewRecorder()
	handler.ServeHTTP(update, request)
	if update.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", update.Code, http.StatusConflict)
	}
}

func TestOrderStatusAuthorizationAndCancellationRules(t *testing.T) {
	tests := []struct {
		name         string
		role         auth.Role
		userID       int64
		status       orders.Status
		next         orders.Status
		customerID   int64
		restaurantID int64
		want         int
	}{
		{"customer cancels own placed order", auth.RoleCustomer, 10, orders.StatusPlaced, orders.StatusCancelled, 10, 20, http.StatusOK},
		{"other customer cannot cancel", auth.RoleCustomer, 11, orders.StatusPlaced, orders.StatusCancelled, 10, 20, http.StatusForbidden},
		{"restaurant cancels accepted order", auth.RoleRestaurant, 20, orders.StatusAccepted, orders.StatusCancelled, 10, 20, http.StatusOK},
		{"admin cancels ready order", auth.RoleAdmin, 30, orders.StatusReady, orders.StatusCancelled, 10, 20, http.StatusOK},
		{"restaurant cannot accept unpaid order", auth.RoleRestaurant, 20, orders.StatusPlaced, orders.StatusAccepted, 10, 20, http.StatusConflict},
		{"unknown status is bad request", auth.RoleRestaurant, 20, orders.StatusPlaced, "UNKNOWN", 10, 20, http.StatusBadRequest},
		{"illegal transition conflicts", auth.RoleRider, 40, orders.StatusPlaced, orders.StatusDelivered, 10, 20, http.StatusConflict},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			repo := orders.NewInMemoryRepository()
			customerID, restaurantID := test.customerID, test.restaurantID
			order, err := repo.Create(context.Background(), orders.Order{
				Customer: "Alice", CustomerID: &customerID, RestaurantID: &restaurantID,
				Status: test.status,
			})
			if err != nil {
				t.Fatalf("create order: %v", err)
			}
			handler := NewHandler(repo)
			request := httptest.NewRequest(http.MethodPost, "/orders/"+order.ID+"/status", strings.NewReader(`{"status":"`+string(test.next)+`"}`))
			request = request.WithContext(context.WithValue(request.Context(), principalContextKey{}, Principal{UserID: test.userID, Role: test.role}))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != test.want {
				t.Fatalf("status = %d, want %d; body=%q", response.Code, test.want, response.Body.String())
			}
		})
	}
}

func TestCreateOrderRejectsInvalidJSONBody(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{"unknown field", `{"customer":"Alice","unexpected":true}`},
		{"multiple JSON values", `{"customer":"Alice"} {}`},
		{"oversized body", `{"customer":"Alice"}` + strings.Repeat(" ", maxOrderRequestBytes)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			testHandler().ServeHTTP(response, newCreateOrderRequest("/orders", "invalid-json", test.body))

			if response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d; body = %q", response.Code, http.StatusBadRequest, response.Body.String())
			}
		})
	}
}

func TestCreateOrderIdempotency(t *testing.T) {
	handler := testHandler()

	missingKey := httptest.NewRecorder()
	handler.ServeHTTP(missingKey, newCreateOrderRequest("/api/orders", "", `{"customer":"Alice"}`))
	if missingKey.Code != http.StatusBadRequest {
		t.Fatalf("missing key status = %d, want %d", missingKey.Code, http.StatusBadRequest)
	}

	first := postOrder(handler, "/api/orders", "request-1", `{"customer":"Alice"}`)
	replay := postOrder(handler, "/api/orders", "request-1", `{"customer":"Alice"}`)
	if first.Code != http.StatusCreated || replay.Code != http.StatusCreated {
		t.Fatalf("create/replay statuses = %d/%d, want %d/%d", first.Code, replay.Code, http.StatusCreated, http.StatusCreated)
	}
	if first.Body.String() != replay.Body.String() {
		t.Fatalf("replayed body = %q, want original body %q", replay.Body.String(), first.Body.String())
	}

	conflict := postOrder(handler, "/api/orders", "request-1", `{"customer":"Bob"}`)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("reused key with different data status = %d, want %d", conflict.Code, http.StatusConflict)
	}

	list := httptest.NewRecorder()
	handler.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/api/orders", nil))
	if strings.Count(list.Body.String(), `"id":`) != 1 {
		t.Fatalf("order list = %q, want exactly one order", list.Body.String())
	}
}

func TestConcurrentCreateOrderIdempotency(t *testing.T) {
	handler := testHandler()
	const requestCount = 20
	responses := make([]*httptest.ResponseRecorder, requestCount)
	var wait sync.WaitGroup

	for index := range responses {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			responses[index] = httptest.NewRecorder()
			handler.ServeHTTP(responses[index], newCreateOrderRequest("/api/orders", "shared-key", `{"customer":"Alice"}`))
		}(index)
	}
	wait.Wait()

	firstBody := responses[0].Body.String()
	for index, response := range responses {
		if response.Code != http.StatusCreated {
			t.Errorf("request %d status = %d, want %d", index, response.Code, http.StatusCreated)
		}
		if response.Body.String() != firstBody {
			t.Errorf("request %d received a different order: %q", index, response.Body.String())
		}
	}

	list := httptest.NewRecorder()
	handler.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/api/orders", nil))
	if strings.Count(list.Body.String(), `"id":`) != 1 {
		t.Fatalf("order list = %q, want exactly one order", list.Body.String())
	}
}

func postOrder(handler http.Handler, path, key, body string) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, newCreateOrderRequest(path, key, body))
	return response
}

func newCreateOrderRequest(path, key, body string) *http.Request {
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	return request
}

func testHandler() http.Handler {
	return NewHandler(orders.NewInMemoryRepository())
}

type failingCreateRepository struct {
	orders.Repository
}

func (repository failingCreateRepository) CreateIdempotent(context.Context, string, orders.Order) (orders.Order, bool, error) {
	return orders.Order{}, false, errors.New("internal diagnostic detail")
}

func randomHTTPTestString(t *testing.T, byteCount int) string {
	t.Helper()
	value := make([]byte, byteCount)
	if _, err := rand.Read(value); err != nil {
		t.Fatalf("generate test data: %v", err)
	}
	return hex.EncodeToString(value)
}

type memoryAuthRepository struct {
	mu     sync.Mutex
	users  map[string]auth.User
	nextID int64
}

func (repository *memoryAuthRepository) CreateUser(_ context.Context, email, passwordHash string, role auth.Role) (auth.User, error) {
	repository.mu.Lock()
	defer repository.mu.Unlock()

	email = strings.ToLower(email)
	if _, exists := repository.users[email]; exists {
		return auth.User{}, auth.ErrEmailExists
	}
	repository.nextID++
	user := auth.User{ID: repository.nextID, Email: email, PasswordHash: passwordHash, Role: role}
	repository.users[email] = user
	return user, nil
}

func (repository *memoryAuthRepository) CreateRider(ctx context.Context, email, passwordHash string, capacity int) (auth.User, error) {
	return repository.CreateUser(ctx, email, passwordHash, auth.RoleRider)
}

func (repository *memoryAuthRepository) GetUserByEmail(_ context.Context, email string) (auth.User, error) {
	repository.mu.Lock()
	defer repository.mu.Unlock()

	user, exists := repository.users[strings.ToLower(email)]
	if !exists {
		return auth.User{}, auth.ErrUserNotFound
	}
	return user, nil
}

func (repository *memoryAuthRepository) SeedAdmin(_ context.Context, email, passwordHash string) error {
	repository.mu.Lock()
	defer repository.mu.Unlock()

	email = strings.ToLower(email)
	if existing, exists := repository.users[email]; exists {
		if existing.Role != auth.RoleAdmin {
			return auth.ErrAdminConflict
		}
		return nil
	}
	repository.nextID++
	repository.users[email] = auth.User{
		ID:           repository.nextID,
		Email:        email,
		PasswordHash: passwordHash,
		Role:         auth.RoleAdmin,
	}
	return nil
}

func TestDispatchHTTPFlowAuthTimeoutAndCapacity(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	authService, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}
	orderRepository := orders.NewInMemoryRepository()
	dispatchStore := dispatch.NewInMemoryStore(orderRepository)

	redisServer := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	t.Cleanup(func() { _ = redisClient.Close() })

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	readClock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	locationStore := riders.NewStoreWithClock(redisClient, func(context.Context) (time.Time, error) {
		return readClock(), nil
	})
	dispatcher, err := dispatch.NewService(dispatchStore, locationStore, dispatch.Config{
		RadiusKm: 5.0,
		OfferTTL: 30 * time.Second,
		Clock:    readClock,
	})
	if err != nil {
		t.Fatalf("create dispatch service: %v", err)
	}
	workerCtx, stopWorker := context.WithCancel(context.Background())
	t.Cleanup(stopWorker)
	go dispatcher.Start(workerCtx, 25*time.Millisecond)

	handler := NewHandlerWithDispatch(orderRepository, authService, true, nil, locationStore, dispatcher)

	password := randomHTTPTestString(t, 24)
	restaurant, err := authService.Register(context.Background(), "rest-dispatch@example.test", password, string(auth.RoleRestaurant))
	if err != nil {
		t.Fatalf("register restaurant: %v", err)
	}
	restaurantToken, err := authService.Login(context.Background(), restaurant.Email, password)
	if err != nil {
		t.Fatalf("login restaurant: %v", err)
	}

	customer, err := authService.Register(context.Background(), "cust-dispatch@example.test", password, string(auth.RoleCustomer))
	if err != nil {
		t.Fatalf("register customer: %v", err)
	}
	customerToken, err := authService.Login(context.Background(), customer.Email, password)
	if err != nil {
		t.Fatalf("login customer: %v", err)
	}

	rider1, err := authService.RegisterRider(context.Background(), "rider1-dispatch@example.test", password, 1)
	if err != nil {
		t.Fatalf("register rider 1: %v", err)
	}
	dispatchStore.SetRiderCapacity(rider1.ID, 1)
	rider1Token, err := authService.Login(context.Background(), rider1.Email, password)
	if err != nil {
		t.Fatalf("login rider 1: %v", err)
	}

	rider2, err := authService.RegisterRider(context.Background(), "rider2-dispatch@example.test", password, 1)
	if err != nil {
		t.Fatalf("register rider 2: %v", err)
	}
	dispatchStore.SetRiderCapacity(rider2.ID, 1)
	rider2Token, err := authService.Login(context.Background(), rider2.Email, password)
	if err != nil {
		t.Fatalf("login rider 2: %v", err)
	}

	// Customer cannot set restaurant location.
	forbiddenLoc := doAuthRequest(t, handler, http.MethodPost, "/api/restaurants/"+strconv.FormatInt(restaurant.ID, 10)+"/location", customerToken, `{"lat":12.9716,"lng":77.5946}`)
	if forbiddenLoc.Code != http.StatusForbidden {
		t.Fatalf("customer set restaurant location status = %d, want %d", forbiddenLoc.Code, http.StatusForbidden)
	}

	// Restaurant sets its own location.
	setLoc := doAuthRequest(t, handler, http.MethodPost, "/api/restaurants/"+strconv.FormatInt(restaurant.ID, 10)+"/location", restaurantToken, `{"lat":12.9716,"lng":77.5946}`)
	if setLoc.Code != http.StatusOK {
		t.Fatalf("set restaurant location status = %d, want %d; body = %q", setLoc.Code, http.StatusOK, setLoc.Body.String())
	}

	// Rider 1 is closer than Rider 2.
	if res := doAuthRequest(t, handler, http.MethodPost, "/api/riders/"+strconv.FormatInt(rider1.ID, 10)+"/location", rider1Token, `{"lat":12.9720,"lng":77.5946}`); res.Code != http.StatusOK {
		t.Fatalf("rider 1 location status = %d", res.Code)
	}
	if res := doAuthRequest(t, handler, http.MethodPost, "/api/riders/"+strconv.FormatInt(rider2.ID, 10)+"/location", rider2Token, `{"lat":12.9800,"lng":77.5946}`); res.Code != http.StatusOK {
		t.Fatalf("rider 2 location status = %d", res.Code)
	}

	// Customer creates order for restaurant.
	createReq := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{"customer":"Alice","restaurant_id":`+strconv.FormatInt(restaurant.ID, 10)+`}`))
	createReq.Header.Set("Authorization", "Bearer "+customerToken)
	createReq.Header.Set("Idempotency-Key", "dispatch-order-1")
	createResp := httptest.NewRecorder()
	handler.ServeHTTP(createResp, createReq)
	if createResp.Code != http.StatusCreated {
		t.Fatalf("create order status = %d, want %d; body = %q", createResp.Code, http.StatusCreated, createResp.Body.String())
	}
	var created orders.Order
	if err := json.Unmarshal(createResp.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode created order: %v", err)
	}

	if _, err := orderRepository.ProcessPaymentWebhook(context.Background(), orders.PaymentEvent{
		ID:        "dispatch-flow-pay-1",
		EventType: "payment.succeeded",
		OrderID:   created.ID,
		Amount:    0,
	}); err != nil {
		t.Fatalf("mark dispatch order paid: %v", err)
	}

	// Restaurant moves order PLACED -> ACCEPTED -> READY (auto-dispatches).
	if res := doAuthRequest(t, handler, http.MethodPatch, "/api/orders/"+created.ID, restaurantToken, `{"status":"ACCEPTED"}`); res.Code != http.StatusOK {
		t.Fatalf("accept order status = %d; body = %q", res.Code, res.Body.String())
	}
	if res := doAuthRequest(t, handler, http.MethodPatch, "/api/orders/"+created.ID, restaurantToken, `{"status":"READY"}`); res.Code != http.StatusOK {
		t.Fatalf("ready order status = %d; body = %q", res.Code, res.Body.String())
	}

	// Nearest rider 1 has a pending offer asynchronously dispatched; rider 2 does not.
	offers1 := waitForRiderOffers(t, handler, rider1.ID, rider1Token, 2*time.Second)
	if len(offers1) != 1 || offers1[0].OrderID != created.ID || offers1[0].OfferID != strconv.FormatInt(offers1[0].ID, 10) {
		t.Fatalf("rider 1 offers = %+v, want 1 offer with offer_id and order_id %s", offers1, created.ID)
	}

	// Rider 2 cannot accept Rider 1's offer.
	hijack := doAuthRequest(t, handler, http.MethodPost, "/api/dispatch/offers/"+offers1[0].OfferID+"/accept", rider2Token, "")
	if hijack.Code != http.StatusForbidden {
		t.Fatalf("rider 2 hijack status = %d, want %d", hijack.Code, http.StatusForbidden)
	}

	// Advance clock by 31s -> offer moves to Rider 2.
	clockMu.Lock()
	now = now.Add(31 * time.Second)
	clockMu.Unlock()
	if err := dispatcher.ProcessPending(context.Background()); err != nil {
		t.Fatalf("process pending: %v", err)
	}

	// Rider 1 late accept fails with 409 Conflict (offer_expired).
	lateAccept := doAuthRequest(t, handler, http.MethodPost, "/api/dispatch/offers/"+offers1[0].OfferID+"/accept", rider1Token, "")
	if lateAccept.Code != http.StatusConflict {
		t.Fatalf("late accept status = %d, want %d; body = %q", lateAccept.Code, http.StatusConflict, lateAccept.Body.String())
	}

	// Rider 2 sees the offer and accepts it.
	offers2 := waitForRiderOffers(t, handler, rider2.ID, rider2Token, 2*time.Second)
	if len(offers2) != 1 || offers2[0].Status != dispatch.OfferPending {
		t.Fatalf("rider 2 offers = %+v, want 1 pending offer", offers2)
	}

	acceptResp := doAuthRequest(t, handler, http.MethodPost, "/api/dispatch/offers/"+offers2[0].OfferID+"/accept", rider2Token, "")
	if acceptResp.Code != http.StatusOK {
		t.Fatalf("rider 2 accept status = %d, want %d; body = %q", acceptResp.Code, http.StatusOK, acceptResp.Body.String())
	}
	var accepted dispatch.AcceptResult
	if err := json.Unmarshal(acceptResp.Body.Bytes(), &accepted); err != nil {
		t.Fatalf("decode accept result: %v", err)
	}
	if accepted.Order.RiderID == nil || *accepted.Order.RiderID != rider2.ID {
		t.Fatalf("accepted order = %+v, want rider_id = %d", accepted.Order, rider2.ID)
	}

	// Dispatch state shows both offers (EXPIRED for rider 1, ACCEPTED for rider 2).
	stateResp := doAuthRequest(t, handler, http.MethodGet, "/api/orders/"+created.ID+"/dispatch", restaurantToken, "")
	if stateResp.Code != http.StatusOK {
		t.Fatalf("get order dispatch status = %d", stateResp.Code)
	}
	var state dispatch.OrderDispatchState
	if err := json.Unmarshal(stateResp.Body.Bytes(), &state); err != nil {
		t.Fatalf("decode dispatch state: %v", err)
	}
	if len(state.Offers) != 2 || state.Offers[0].Status != dispatch.OfferExpired || state.Offers[1].Status != dispatch.OfferAccepted {
		t.Fatalf("dispatch offers history = %+v", state.Offers)
	}
}

func doAuthRequest(t *testing.T, handler http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	var bodyReader *strings.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	} else {
		bodyReader = strings.NewReader("")
	}
	req := httptest.NewRequest(method, path, bodyReader)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	return resp
}

func TestPaymentWebhookAndAcceptGate(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	authService, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}
	orderRepository := orders.NewInMemoryRepository()

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	readClock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	webhookSecret := randomHTTPTestString(t, 24)
	handler := NewHandlerWithOptions(HandlerOptions{
		Repository:           orderRepository,
		AuthService:          authService,
		PaymentProcessor:     orderRepository,
		PaymentWebhookSecret: webhookSecret,
		Now:                  readClock,
	})

	password := randomHTTPTestString(t, 24)
	restaurant, err := authService.Register(context.Background(), "rest-pay@example.test", password, string(auth.RoleRestaurant))
	if err != nil {
		t.Fatalf("register restaurant: %v", err)
	}
	restaurantToken, err := authService.Login(context.Background(), restaurant.Email, password)
	if err != nil {
		t.Fatalf("login restaurant: %v", err)
	}
	customer, err := authService.Register(context.Background(), "cust-pay@example.test", password, string(auth.RoleCustomer))
	if err != nil {
		t.Fatalf("register customer: %v", err)
	}
	customerToken, err := authService.Login(context.Background(), customer.Email, password)
	if err != nil {
		t.Fatalf("login customer: %v", err)
	}

	// Create order with total = 49900 paise.
	createReq := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{"customer":"Alice","restaurant_id":`+strconv.FormatInt(restaurant.ID, 10)+`,"total":49900}`))
	createReq.Header.Set("Authorization", "Bearer "+customerToken)
	createReq.Header.Set("Idempotency-Key", "pay-order-1")
	createResp := httptest.NewRecorder()
	handler.ServeHTTP(createResp, createReq)
	if createResp.Code != http.StatusCreated {
		t.Fatalf("create order status = %d, want %d; body = %q", createResp.Code, http.StatusCreated, createResp.Body.String())
	}
	var order1 orders.Order
	if err := json.Unmarshal(createResp.Body.Bytes(), &order1); err != nil {
		t.Fatalf("decode order1: %v", err)
	}

	// Restaurant cannot accept before payment.
	beforePay := doAuthRequest(t, handler, http.MethodPost, "/api/orders/"+order1.ID+"/status", restaurantToken, `{"status":"ACCEPTED"}`)
	if beforePay.Code != http.StatusConflict {
		t.Fatalf("accept before payment status = %d, want %d; body = %q", beforePay.Code, http.StatusConflict, beforePay.Body.String())
	}

	validBody := `{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"` + order1.ID + `","amount":49900}}`

	// Missing / malformed / forged / changed-body / stale-timestamp signatures -> 401.
	for _, tc := range []struct {
		name      string
		signature string
		body      string
	}{
		{"missing signature", "", validBody},
		{"malformed signature", "t=abc,v1=deadbeef", validBody},
		{"forged signature", signWebhook(now.Unix(), validBody, "wrong-secret"), validBody},
		{"changed body", signWebhook(now.Unix(), validBody, webhookSecret), `{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"` + order1.ID + `","amount":49901}}`},
		{"old timestamp (>5m)", signWebhook(now.Add(-5*time.Minute-time.Second).Unix(), validBody, webhookSecret), validBody},
		{"future timestamp (>5m)", signWebhook(now.Add(5*time.Minute+time.Second).Unix(), validBody, webhookSecret), validBody},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/payments/webhook", strings.NewReader(tc.body))
			if tc.signature != "" {
				req.Header.Set("X-Signature", tc.signature)
			}
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)
			if resp.Code != http.StatusUnauthorized {
				t.Fatalf("%s status = %d, want %d; body = %q", tc.name, resp.Code, http.StatusUnauthorized, resp.Body.String())
			}
		})
	}

	// Wrong amount -> 400.
	wrongAmtBody := `{"id":"evt_wrong_amt","type":"payment.succeeded","data":{"order_id":"` + order1.ID + `","amount":100}}`
	wrongAmtResp := postSignedWebhook(handler, wrongAmtBody, now.Unix(), webhookSecret)
	if wrongAmtResp.Code != http.StatusBadRequest {
		t.Fatalf("wrong amount status = %d, want %d; body = %q", wrongAmtResp.Code, http.StatusBadRequest, wrongAmtResp.Body.String())
	}

	// Unknown order -> 404.
	unknownBody := `{"id":"evt_unknown","type":"payment.succeeded","data":{"order_id":"999999","amount":49900}}`
	unknownResp := postSignedWebhook(handler, unknownBody, now.Unix(), webhookSecret)
	if unknownResp.Code != http.StatusNotFound {
		t.Fatalf("unknown order status = %d, want %d; body = %q", unknownResp.Code, http.StatusNotFound, unknownResp.Body.String())
	}

	// Valid webhook (no JWT!) -> 200 and sets paid_at.
	validResp := postSignedWebhook(handler, validBody, now.Unix(), webhookSecret)
	if validResp.Code != http.StatusOK {
		t.Fatalf("valid webhook status = %d, want %d; body = %q", validResp.Code, http.StatusOK, validResp.Body.String())
	}
	var payRes orders.PaymentResult
	if err := json.Unmarshal(validResp.Body.Bytes(), &payRes); err != nil {
		t.Fatalf("decode payment result: %v", err)
	}
	if payRes.Replayed || payRes.Order.PaidAt == nil {
		t.Fatalf("payment result = %+v, want non-replayed with paid_at set", payRes)
	}
	firstPaidAt := *payRes.Order.PaidAt

	// Replay same event -> 200, no second change.
	replayResp := postSignedWebhook(handler, validBody, now.Unix(), webhookSecret)
	if replayResp.Code != http.StatusOK {
		t.Fatalf("replay status = %d, want %d", replayResp.Code, http.StatusOK)
	}
	var replayRes orders.PaymentResult
	if err := json.Unmarshal(replayResp.Body.Bytes(), &replayRes); err != nil {
		t.Fatalf("decode replay result: %v", err)
	}
	if !replayRes.Replayed || replayRes.Order.PaidAt == nil || !replayRes.Order.PaidAt.Equal(firstPaidAt) {
		t.Fatalf("replay result = %+v, want replayed=true with unchanged paid_at=%v", replayRes, firstPaidAt)
	}

	// Restaurant can accept after payment.
	afterPay := doAuthRequest(t, handler, http.MethodPost, "/api/orders/"+order1.ID+"/status", restaurantToken, `{"status":"ACCEPTED"}`)
	if afterPay.Code != http.StatusOK {
		t.Fatalf("accept after payment status = %d, want %d; body = %q", afterPay.Code, http.StatusOK, afterPay.Body.String())
	}

	// 20 parallel duplicate webhook calls on a second order.
	create2Req := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{"customer":"Bob","restaurant_id":`+strconv.FormatInt(restaurant.ID, 10)+`,"total":25000}`))
	create2Req.Header.Set("Authorization", "Bearer "+customerToken)
	create2Req.Header.Set("Idempotency-Key", "pay-order-2")
	create2Resp := httptest.NewRecorder()
	handler.ServeHTTP(create2Resp, create2Req)
	var order2 orders.Order
	if err := json.Unmarshal(create2Resp.Body.Bytes(), &order2); err != nil {
		t.Fatalf("decode order2: %v", err)
	}

	parallelBody := `{"id":"evt_parallel_2","type":"payment.succeeded","data":{"order_id":"` + order2.ID + `","amount":25000}}`
	const workers = 20
	var wg sync.WaitGroup
	var freshWins atomic.Int32
	results := make([]*httptest.ResponseRecorder, workers)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx] = postSignedWebhook(handler, parallelBody, now.Unix(), webhookSecret)
		}(i)
	}
	close(start)
	wg.Wait()

	for i, resp := range results {
		if resp.Code != http.StatusOK {
			t.Fatalf("parallel worker %d status = %d; body = %q", i, resp.Code, resp.Body.String())
		}
		var r orders.PaymentResult
		if err := json.Unmarshal(resp.Body.Bytes(), &r); err != nil {
			t.Fatalf("parallel worker %d decode: %v", i, err)
		}
		if r.Order.PaidAt == nil {
			t.Fatalf("parallel worker %d missing paid_at", i)
		}
		if !r.Replayed {
			freshWins.Add(1)
		}
	}
	if freshWins.Load() != 1 {
		t.Fatalf("parallel freshWins = %d, want exactly 1", freshWins.Load())
	}

	// Cancelled order must not be reopened by webhook.
	create3Req := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{"customer":"Carol","restaurant_id":`+strconv.FormatInt(restaurant.ID, 10)+`,"total":15000}`))
	create3Req.Header.Set("Authorization", "Bearer "+customerToken)
	create3Req.Header.Set("Idempotency-Key", "pay-order-3")
	create3Resp := httptest.NewRecorder()
	handler.ServeHTTP(create3Resp, create3Req)
	var order3 orders.Order
	_ = json.Unmarshal(create3Resp.Body.Bytes(), &order3)

	if cancelResp := doAuthRequest(t, handler, http.MethodPatch, "/api/orders/"+order3.ID, customerToken, `{"status":"CANCELLED"}`); cancelResp.Code != http.StatusOK {
		t.Fatalf("cancel order3 status = %d", cancelResp.Code)
	}
	cancelledBody := `{"id":"evt_cancelled_3","type":"payment.succeeded","data":{"order_id":"` + order3.ID + `","amount":15000}}`
	cancelledResp := postSignedWebhook(handler, cancelledBody, now.Unix(), webhookSecret)
	if cancelledResp.Code != http.StatusOK {
		t.Fatalf("cancelled webhook status = %d, want %d", cancelledResp.Code, http.StatusOK)
	}
	var cancelledRes orders.PaymentResult
	_ = json.Unmarshal(cancelledResp.Body.Bytes(), &cancelledRes)
	if cancelledRes.Order.Status != orders.StatusCancelled || cancelledRes.Order.PaidAt != nil {
		t.Fatalf("cancelled order was mutated: %+v", cancelledRes.Order)
	}
}

func signWebhook(ts int64, body, secret string) string {
	tStr := strconv.FormatInt(ts, 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(tStr))
	mac.Write([]byte("."))
	mac.Write([]byte(body))
	return "t=" + tStr + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}

func postSignedWebhook(handler http.Handler, body string, ts int64, secret string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/payments/webhook", strings.NewReader(body))
	req.Header.Set("X-Signature", signWebhook(ts, body, secret))
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	return resp
}

type sseMessage struct {
	id    string
	event string
	data  string
}

func readNextSSEEvent(t *testing.T, scanner *bufio.Scanner) sseMessage {
	t.Helper()
	var msg sseMessage
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if msg.event != "" || msg.data != "" {
				return msg
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "id: ") {
			msg.id = strings.TrimPrefix(line, "id: ")
		} else if strings.HasPrefix(line, "event: ") {
			msg.event = strings.TrimPrefix(line, "event: ")
		} else if strings.HasPrefix(line, "data: ") {
			msg.data = strings.TrimPrefix(line, "data: ")
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("read SSE stream: %v", err)
	}
	t.Fatal("SSE stream ended unexpectedly")
	return sseMessage{}
}

func waitForRiderOffers(t *testing.T, handler http.Handler, riderID int64, token string, timeout time.Duration) []riderOfferView {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp := doAuthRequest(t, handler, http.MethodGet, "/api/riders/"+strconv.FormatInt(riderID, 10)+"/offers", token, "")
		if resp.Code == http.StatusOK {
			var parsed riderOffersResponse
			if err := json.Unmarshal(resp.Body.Bytes(), &parsed); err == nil && len(parsed.Offers) > 0 {
				return parsed.Offers
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for offers for rider %d", riderID)
	return nil
}

func TestOrderTrackingSSE(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	authService, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}
	orderRepository := orders.NewInMemoryRepository()
	dispatchStore := dispatch.NewInMemoryStore(orderRepository)

	redisServer := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	t.Cleanup(func() { _ = redisClient.Close() })
	locationStore := riders.NewStore(redisClient)

	trackingHub := tracking.NewHub()
	var dispatcher *dispatch.Service
	dispatcher, err = dispatch.NewService(dispatchStore, locationStore, dispatch.Config{
		RadiusKm: 5.0,
		OfferTTL: 30 * time.Second,
		OnOrderAssigned: func(ctx context.Context, order orders.Order) {
			event := BuildTrackingEvent(ctx, "status", order, locationStore, dispatcher, nil)
			trackingHub.Publish(order.ID, event)
		},
	})
	if err != nil {
		t.Fatalf("create dispatch service: %v", err)
	}
	workerCtx, stopWorker := context.WithCancel(context.Background())
	t.Cleanup(stopWorker)
	go dispatcher.Start(workerCtx, 25*time.Millisecond)

	webhookSecret := randomHTTPTestString(t, 24)
	handler := NewHandlerWithOptions(HandlerOptions{
		Repository:           orderRepository,
		AuthService:          authService,
		LocationStore:        locationStore,
		Dispatcher:           dispatcher,
		PaymentProcessor:     orderRepository,
		PaymentWebhookSecret: webhookSecret,
		TrackingHub:          trackingHub,
		HeartbeatInterval:    50 * time.Millisecond,
	})

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	password := randomHTTPTestString(t, 24)
	restaurant, _ := authService.Register(context.Background(), "track-rest@example.test", password, string(auth.RoleRestaurant))
	restaurantToken, _ := authService.Login(context.Background(), restaurant.Email, password)

	owner, _ := authService.Register(context.Background(), "track-owner@example.test", password, string(auth.RoleCustomer))
	ownerToken, _ := authService.Login(context.Background(), owner.Email, password)

	otherCustomer, _ := authService.Register(context.Background(), "track-other@example.test", password, string(auth.RoleCustomer))
	otherToken, _ := authService.Login(context.Background(), otherCustomer.Email, password)

	rider, _ := authService.RegisterRider(context.Background(), "track-rider@example.test", password, 2)
	dispatchStore.SetRiderCapacity(rider.ID, 2)
	riderToken, _ := authService.Login(context.Background(), rider.Email, password)

	// Set restaurant and rider locations.
	if res := doAuthRequest(t, handler, http.MethodPost, "/api/restaurants/"+strconv.FormatInt(restaurant.ID, 10)+"/location", restaurantToken, `{"lat":12.9716,"lng":77.5946}`); res.Code != http.StatusOK {
		t.Fatalf("set restaurant location status = %d", res.Code)
	}
	if res := doAuthRequest(t, handler, http.MethodPost, "/api/riders/"+strconv.FormatInt(rider.ID, 10)+"/location", riderToken, `{"lat":12.9616,"lng":77.5946}`); res.Code != http.StatusOK {
		t.Fatalf("set rider initial location status = %d", res.Code)
	}

	// Create order with delivery coordinates.
	createBody := `{"customer":"Owner","restaurant_id":` + strconv.FormatInt(restaurant.ID, 10) + `,"delivery_lat":12.9916,"delivery_lng":77.5946,"total":10000}`
	createReq := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(createBody))
	createReq.Header.Set("Authorization", "Bearer "+ownerToken)
	createReq.Header.Set("Idempotency-Key", "track-order-1")
	createResp := httptest.NewRecorder()
	handler.ServeHTTP(createResp, createReq)
	if createResp.Code != http.StatusCreated {
		t.Fatalf("create order status = %d; body = %q", createResp.Code, createResp.Body.String())
	}
	var order orders.Order
	_ = json.Unmarshal(createResp.Body.Bytes(), &order)

	// Idempotency key with different delivery coordinates -> 409 Conflict.
	diffDelivBody := `{"customer":"Owner","restaurant_id":` + strconv.FormatInt(restaurant.ID, 10) + `,"delivery_lat":12.9999,"delivery_lng":77.5946,"total":10000}`
	diffReq := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(diffDelivBody))
	diffReq.Header.Set("Authorization", "Bearer "+ownerToken)
	diffReq.Header.Set("Idempotency-Key", "track-order-1")
	diffResp := httptest.NewRecorder()
	handler.ServeHTTP(diffResp, diffReq)
	if diffResp.Code != http.StatusConflict {
		t.Fatalf("idempotency conflict with changed delivery coords status = %d, want %d", diffResp.Code, http.StatusConflict)
	}

	// Delivery coords cannot be modified via PATCH/PUT.
	patchDeliv := doAuthRequest(t, handler, http.MethodPatch, "/api/orders/"+order.ID, ownerToken, `{"delivery_lat":13.0,"delivery_lng":77.6}`)
	if patchDeliv.Code != http.StatusBadRequest {
		t.Fatalf("patch delivery coords status = %d, want %d", patchDeliv.Code, http.StatusBadRequest)
	}

	// Other customer gets 403 on /track.
	otherTrack := doAuthRequest(t, handler, http.MethodGet, "/api/orders/"+order.ID+"/track", otherToken, "")
	if otherTrack.Code != http.StatusForbidden {
		t.Fatalf("other customer track status = %d, want %d", otherTrack.Code, http.StatusForbidden)
	}

	// Owner connects to SSE /api/orders/{id}/track.
	streamCtx, cancelStream := context.WithCancel(context.Background())
	defer cancelStream()
	sseReq, err := http.NewRequestWithContext(streamCtx, http.MethodGet, server.URL+"/api/orders/"+order.ID+"/track", nil)
	if err != nil {
		t.Fatalf("build SSE request: %v", err)
	}
	sseReq.Header.Set("Authorization", "Bearer "+ownerToken)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("connect SSE: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want %d", sseResp.StatusCode, http.StatusOK)
	}

	scanner := bufio.NewScanner(sseResp.Body)
	initialMsg := readNextSSEEvent(t, scanner)
	if initialMsg.event != "status" {
		t.Fatalf("initial event = %q, want status", initialMsg.event)
	}
	var initialPayload tracking.Event
	_ = json.Unmarshal([]byte(initialMsg.data), &initialPayload)
	if initialPayload.Status != orders.StatusPlaced || initialPayload.ETA != nil {
		t.Fatalf("initial payload = %+v, want PLACED with nil ETA", initialPayload)
	}

	// Pay, accept, mark READY, and have rider accept offer.
	postSignedWebhook(handler, `{"id":"evt_track_1","type":"payment.succeeded","data":{"order_id":"`+order.ID+`","amount":10000}}`, time.Now().UTC().Unix(), webhookSecret)
	if res := doAuthRequest(t, handler, http.MethodPatch, "/api/orders/"+order.ID, restaurantToken, `{"status":"ACCEPTED"}`); res.Code != http.StatusOK {
		t.Fatalf("accept order status = %d", res.Code)
	}
	acceptedMsg := readNextSSEEvent(t, scanner)
	if acceptedMsg.event != "status" {
		t.Fatalf("accepted event = %q, want status", acceptedMsg.event)
	}

	if res := doAuthRequest(t, handler, http.MethodPatch, "/api/orders/"+order.ID, restaurantToken, `{"status":"READY"}`); res.Code != http.StatusOK {
		t.Fatalf("ready order status = %d", res.Code)
	}
	readyMsg := readNextSSEEvent(t, scanner)
	if readyMsg.event != "status" {
		t.Fatalf("ready event = %q, want status", readyMsg.event)
	}

	offers := waitForRiderOffers(t, handler, rider.ID, riderToken, 2*time.Second)
	if res := doAuthRequest(t, handler, http.MethodPost, "/api/dispatch/offers/"+offers[0].OfferID+"/accept", riderToken, ""); res.Code != http.StatusOK {
		t.Fatalf("rider accept offer status = %d", res.Code)
	}

	assignedMsg := readNextSSEEvent(t, scanner)
	if assignedMsg.id == "" {
		t.Fatal("expected SSE event id on assigned message")
	}
	var assignedPayload tracking.Event
	_ = json.Unmarshal([]byte(assignedMsg.data), &assignedPayload)
	if assignedPayload.ETA == nil || assignedPayload.Location == nil {
		t.Fatalf("assigned payload = %+v, want non-nil ETA and location", assignedPayload)
	}
	initialETA := *assignedPayload.ETA

	// Rider moves closer to restaurant -> location event arrives and ETA decreases.
	if res := doAuthRequest(t, handler, http.MethodPost, "/api/riders/"+strconv.FormatInt(rider.ID, 10)+"/location", riderToken, `{"lat":12.9710,"lng":77.5946}`); res.Code != http.StatusOK {
		t.Fatalf("rider move ping status = %d", res.Code)
	}
	locMsg := readNextSSEEvent(t, scanner)
	if locMsg.event != "location" || locMsg.id == "" {
		t.Fatalf("move event = %+v, want location with id", locMsg)
	}
	var locPayload tracking.Event
	_ = json.Unmarshal([]byte(locMsg.data), &locPayload)
	if locPayload.ETA == nil || *locPayload.ETA >= initialETA {
		t.Fatalf("moved ETA = %v, want < initialETA (%d)", locPayload.ETA, initialETA)
	}

	// Disconnect and reconnect with Last-Event-ID -> fresh snapshot synced and cleanup confirmed.
	cancelStream()
	_ = sseResp.Body.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if trackingHub.SubscriberCount(order.ID) == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if count := trackingHub.SubscriberCount(order.ID); count != 0 {
		t.Fatalf("subscriber count after disconnect = %d, want 0", count)
	}

	reconnCtx, cancelReconn := context.WithCancel(context.Background())
	defer cancelReconn()
	reconnReq, _ := http.NewRequestWithContext(reconnCtx, http.MethodGet, server.URL+"/api/orders/"+order.ID+"/track", nil)
	reconnReq.Header.Set("Authorization", "Bearer "+ownerToken)
	reconnReq.Header.Set("Last-Event-ID", locMsg.id)
	reconnResp, err := http.DefaultClient.Do(reconnReq)
	if err != nil || reconnResp.StatusCode != http.StatusOK {
		t.Fatalf("reconnect SSE err=%v resp=%v", err, reconnResp)
	}
	defer reconnResp.Body.Close()
	reconnMsg := readNextSSEEvent(t, bufio.NewScanner(reconnResp.Body))
	if reconnMsg.event != "status" {
		t.Fatalf("reconnect catch-up event = %q, want status", reconnMsg.event)
	}
	var reconnPayload tracking.Event
	_ = json.Unmarshal([]byte(reconnMsg.data), &reconnPayload)
	if reconnPayload.RiderID == nil || *reconnPayload.RiderID != rider.ID || reconnPayload.ETA == nil {
		t.Fatalf("reconnect snapshot = %+v, want assigned rider and ETA", reconnPayload)
	}
	cancelReconn()
	_ = reconnResp.Body.Close()
}

type fakeSupportAI struct {
	called int
	fn     func(ctx context.Context, systemPrompt, question string, tools []support.ToolDefinition, exec support.ToolExecutor) (string, error)
}

func (f *fakeSupportAI) Ask(ctx context.Context, systemPrompt, question string, tools []support.ToolDefinition, exec support.ToolExecutor) (string, error) {
	f.called++
	return f.fn(ctx, systemPrompt, question, tools, exec)
}

func TestSupportAskAndAdminDelays(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	authService, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}
	orderRepository := orders.NewInMemoryRepository()

	fakeAI := &fakeSupportAI{
		fn: func(ctx context.Context, systemPrompt, question string, tools []support.ToolDefinition, exec support.ToolExecutor) (string, error) {
			if _, err := exec(ctx, "get_order_status"); err != nil {
				return "", err
			}
			if _, err := exec(ctx, "get_rider_eta"); err != nil {
				return "", err
			}
			return "Order is placed and awaiting payment.", nil
		},
	}
	supportService := support.NewService(nil, nil, fakeAI)

	handler := NewHandlerWithOptions(HandlerOptions{
		Repository:     orderRepository,
		AuthService:    authService,
		SupportService: supportService,
	})

	password := randomHTTPTestString(t, 24)
	owner, _ := authService.Register(context.Background(), "sup-owner@example.test", password, string(auth.RoleCustomer))
	ownerToken, _ := authService.Login(context.Background(), owner.Email, password)

	other, _ := authService.Register(context.Background(), "sup-other@example.test", password, string(auth.RoleCustomer))
	otherToken, _ := authService.Login(context.Background(), other.Email, password)

	adminEmail := "sup-admin@example.test"
	_ = authService.SeedAdmin(context.Background(), adminEmail, password)
	adminToken, _ := authService.Login(context.Background(), adminEmail, password)

	createReq := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{"customer":"Owner"}`))
	createReq.Header.Set("Authorization", "Bearer "+ownerToken)
	createReq.Header.Set("Idempotency-Key", "sup-order-1")
	createResp := httptest.NewRecorder()
	handler.ServeHTTP(createResp, createReq)
	var created orders.Order
	_ = json.Unmarshal(createResp.Body.Bytes(), &created)

	// Other customer gets 403 and AI is NOT called.
	otherResp := doAuthRequest(t, handler, http.MethodPost, "/api/support/ask", otherToken, `{"order_id":"`+created.ID+`","question":"Where is my order?"}`)
	if otherResp.Code != http.StatusForbidden || fakeAI.called != 0 {
		t.Fatalf("other customer status=%d called=%d, want 403 and 0", otherResp.Code, fakeAI.called)
	}

	// Unknown order gets 404 and AI is NOT called.
	missingResp := doAuthRequest(t, handler, http.MethodPost, "/api/support/ask", ownerToken, `{"order_id":"999999","question":"Where is my order?"}`)
	if missingResp.Code != http.StatusNotFound || fakeAI.called != 0 {
		t.Fatalf("unknown order status=%d called=%d, want 404 and 0", missingResp.Code, fakeAI.called)
	}

	// Overlong question (>500 chars) gets 400.
	longQ := strings.Repeat("a", support.MaxQuestionLength+1)
	longResp := doAuthRequest(t, handler, http.MethodPost, "/api/support/ask", ownerToken, `{"order_id":"`+created.ID+`","question":"`+longQ+`"}`)
	if longResp.Code != http.StatusBadRequest {
		t.Fatalf("overlong question status = %d, want 400", longResp.Code)
	}

	// Owner gets 200 with DB status.
	ownerResp := doAuthRequest(t, handler, http.MethodPost, "/api/support/ask", ownerToken, `{"order_id":"`+created.ID+`","question":"Where is my order?"}`)
	if ownerResp.Code != http.StatusOK {
		t.Fatalf("owner ask status = %d; body = %q", ownerResp.Code, ownerResp.Body.String())
	}
	var askRes support.AskResponse
	_ = json.Unmarshal(ownerResp.Body.Bytes(), &askRes)
	if askRes.Status != orders.StatusPlaced || askRes.Answer == "" {
		t.Fatalf("askRes = %+v", askRes)
	}

	// Customer cannot access /api/admin/orders/delays (403); admin gets 200.
	custDelays := doAuthRequest(t, handler, http.MethodGet, "/api/admin/orders/delays", ownerToken, "")
	if custDelays.Code != http.StatusForbidden {
		t.Fatalf("customer delays status = %d, want 403", custDelays.Code)
	}
	adminDelays := doAuthRequest(t, handler, http.MethodGet, "/api/admin/orders/delays", adminToken, "")
	if adminDelays.Code != http.StatusOK {
		t.Fatalf("admin delays status = %d; body = %q", adminDelays.Code, adminDelays.Body.String())
	}
	var delaysRes support.DelaysResponse
	_ = json.Unmarshal(adminDelays.Body.Bytes(), &delaysRes)
	if len(delaysRes.Delays) != 1 || delaysRes.Delays[0].OrderID != created.ID {
		t.Fatalf("delaysRes = %+v", delaysRes)
	}
}

func TestRateLimitingTriggersResetsAndSkipsLoadTestRoutes(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	authService, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}
	orderRepository := orders.NewInMemoryRepository()
	supportService := support.NewService(nil, nil, nil)

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	readClock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	authLimiter := NewRateLimiter(2, time.Minute, readClock)
	supportLimiter := NewRateLimiter(2, time.Minute, readClock)

	handler := NewHandlerWithOptions(HandlerOptions{
		Repository:         orderRepository,
		AuthService:        authService,
		EnableEval:         true,
		SupportService:     supportService,
		AuthRateLimiter:    authLimiter,
		SupportRateLimiter: supportLimiter,
	})

	password := randomHTTPTestString(t, 24)
	// 1. Register limited by IP (limit=2): 3rd request from same IP -> 429 with Retry-After + error envelope.
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/auth/register", strings.NewReader(`{"email":"rl-`+strconv.Itoa(i)+`@example.test","password":"`+password+`","role":"customer"}`))
		req.RemoteAddr = "198.51.100.10:1234"
		resp := httptest.NewRecorder()
		handler.ServeHTTP(resp, req)
		if resp.Code != http.StatusCreated {
			t.Fatalf("register %d status = %d, want 201", i, resp.Code)
		}
	}
	blockedReg := httptest.NewRequest(http.MethodPost, "/api/auth/register", strings.NewReader(`{"email":"rl-2@example.test","password":"`+password+`","role":"customer"}`))
	blockedReg.RemoteAddr = "198.51.100.10:5678"
	blockedRegResp := httptest.NewRecorder()
	handler.ServeHTTP(blockedRegResp, blockedReg)
	if blockedRegResp.Code != http.StatusTooManyRequests {
		t.Fatalf("3rd register status = %d, want 429", blockedRegResp.Code)
	}
	if blockedRegResp.Header().Get("Retry-After") == "" || !strings.Contains(blockedRegResp.Body.String(), `"code":"rate_limited"`) {
		t.Fatalf("rate limit response missing Retry-After or envelope: header=%q body=%q", blockedRegResp.Header().Get("Retry-After"), blockedRegResp.Body.String())
	}

	// Different IP is not blocked.
	otherIPReg := httptest.NewRequest(http.MethodPost, "/api/auth/register", strings.NewReader(`{"email":"rl-other@example.test","password":"`+password+`","role":"customer"}`))
	otherIPReg.RemoteAddr = "198.51.100.11:1234"
	otherIPResp := httptest.NewRecorder()
	handler.ServeHTTP(otherIPResp, otherIPReg)
	if otherIPResp.Code != http.StatusCreated {
		t.Fatalf("other IP register status = %d, want 201", otherIPResp.Code)
	}

	// Advance clock by 61s -> window resets.
	clockMu.Lock()
	now = now.Add(61 * time.Second)
	clockMu.Unlock()
	resetReg := httptest.NewRequest(http.MethodPost, "/api/auth/register", strings.NewReader(`{"email":"rl-reset@example.test","password":"`+password+`","role":"customer"}`))
	resetReg.RemoteAddr = "198.51.100.10:9999"
	resetResp := httptest.NewRecorder()
	handler.ServeHTTP(resetResp, resetReg)
	if resetResp.Code != http.StatusCreated {
		t.Fatalf("register after reset status = %d, want 201", resetResp.Code)
	}

	// 2. Support/ask limited by user (limit=2): 3rd request -> 429, resets after window.
	token, _ := authService.Login(context.Background(), "rl-0@example.test", password)
	createReq := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{"customer":"RL"}`))
	createReq.Header.Set("Authorization", "Bearer "+token)
	createReq.Header.Set("Idempotency-Key", "rl-order-1")
	createResp := httptest.NewRecorder()
	handler.ServeHTTP(createResp, createReq)
	var created orders.Order
	_ = json.Unmarshal(createResp.Body.Bytes(), &created)

	for i := 0; i < 2; i++ {
		resp := doAuthRequest(t, handler, http.MethodPost, "/api/support/ask", token, `{"order_id":"`+created.ID+`","question":"Where is my order?"}`)
		if resp.Code != http.StatusOK {
			t.Fatalf("support ask %d status = %d, want 200", i, resp.Code)
		}
	}
	blockedAsk := doAuthRequest(t, handler, http.MethodPost, "/api/support/ask", token, `{"order_id":"`+created.ID+`","question":"Where is my order?"}`)
	if blockedAsk.Code != http.StatusTooManyRequests || blockedAsk.Header().Get("Retry-After") == "" {
		t.Fatalf("3rd support ask status = %d, retry-after = %q, want 429", blockedAsk.Code, blockedAsk.Header().Get("Retry-After"))
	}

	clockMu.Lock()
	now = now.Add(61 * time.Second)
	clockMu.Unlock()
	resetAsk := doAuthRequest(t, handler, http.MethodPost, "/api/support/ask", token, `{"order_id":"`+created.ID+`","question":"Where is my order?"}`)
	if resetAsk.Code != http.StatusOK {
		t.Fatalf("support ask after reset status = %d, want 200", resetAsk.Code)
	}

	// 3. Load-test endpoints (eval hook, order creation) are NOT rate limited.
	for i := 0; i < 5; i++ {
		evalResp := doAuthRequest(t, handler, http.MethodPost, "/api/eval/actors", "", `{"riders":0,"restaurants":0,"customers":0,"near":{"lat":0,"lng":0},"rider_capacity":2}`)
		if evalResp.Code != http.StatusOK {
			t.Fatalf("eval %d status = %d, want 200 (must not be rate limited)", i, evalResp.Code)
		}
		ordReq := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{"customer":"Load"}`))
		ordReq.Header.Set("Authorization", "Bearer "+token)
		ordReq.Header.Set("Idempotency-Key", "load-ord-"+strconv.Itoa(i))
		ordResp := httptest.NewRecorder()
		handler.ServeHTTP(ordResp, ordReq)
		if ordResp.Code != http.StatusCreated {
			t.Fatalf("order create %d status = %d, want 201 (must not be rate limited)", i, ordResp.Code)
		}
	}
}

func TestDocsAndOpenAPISpecParity(t *testing.T) {
	handler := testHandler()

	docsResp := httptest.NewRecorder()
	handler.ServeHTTP(docsResp, httptest.NewRequest(http.MethodGet, "/docs", nil))
	if docsResp.Code != http.StatusOK || !strings.Contains(docsResp.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("/docs status=%d ct=%q", docsResp.Code, docsResp.Header().Get("Content-Type"))
	}
	if !strings.Contains(docsResp.Body.String(), "/openapi.yaml") {
		t.Fatal("/docs HTML missing /openapi.yaml reference")
	}

	specResp := httptest.NewRecorder()
	handler.ServeHTTP(specResp, httptest.NewRequest(http.MethodGet, "/openapi.yaml", nil))
	if specResp.Code != http.StatusOK {
		t.Fatalf("/openapi.yaml status = %d, want 200", specResp.Code)
	}
	rootSpec, err := os.ReadFile(filepath.Join("..", "..", "openapi.yaml"))
	if err != nil {
		t.Fatalf("read root openapi.yaml: %v", err)
	}
	if specResp.Body.String() != string(rootSpec) {
		t.Fatal("served /openapi.yaml differs from repository root openapi.yaml")
	}
}

func TestOrderOwnershipAndHorizontalAuthorization(t *testing.T) {
	userRepository := &memoryAuthRepository{users: make(map[string]auth.User)}
	authService, err := auth.NewService(userRepository, randomHTTPTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}
	orderRepository := orders.NewInMemoryRepository()
	handler := NewHandlerWithAuth(orderRepository, authService, nil)

	password := randomHTTPTestString(t, 24)
	custA, _ := authService.Register(context.Background(), "own-a@example.test", password, string(auth.RoleCustomer))
	tokenA, _ := authService.Login(context.Background(), custA.Email, password)
	custB, _ := authService.Register(context.Background(), "own-b@example.test", password, string(auth.RoleCustomer))
	tokenB, _ := authService.Login(context.Background(), custB.Email, password)
	rest, _ := authService.Register(context.Background(), "own-rest@example.test", password, string(auth.RoleRestaurant))
	restToken, _ := authService.Login(context.Background(), rest.Email, password)
	_ = authService.SeedAdmin(context.Background(), "own-admin@example.test", password)
	adminToken, _ := authService.Login(context.Background(), "own-admin@example.test", password)

	// Restaurant cannot create customer order when authenticated.
	restCreate := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{"customer":"Bad"}`))
	restCreate.Header.Set("Authorization", "Bearer "+restToken)
	restCreate.Header.Set("Idempotency-Key", "rest-create")
	restCreateResp := httptest.NewRecorder()
	handler.ServeHTTP(restCreateResp, restCreate)
	if restCreateResp.Code != http.StatusForbidden {
		t.Fatalf("restaurant create order status = %d, want 403", restCreateResp.Code)
	}

	// Customer A creates order for restaurant (using string restaurant_id too!).
	createA := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{"customer":"CustA","restaurant_id":"`+strconv.FormatInt(rest.ID, 10)+`","total":1500}`))
	createA.Header.Set("Authorization", "Bearer "+tokenA)
	createA.Header.Set("Idempotency-Key", "cust-a-order")
	respA := httptest.NewRecorder()
	handler.ServeHTTP(respA, createA)
	if respA.Code != http.StatusCreated {
		t.Fatalf("cust A create status = %d; body = %q", respA.Code, respA.Body.String())
	}
	var orderA orders.Order
	_ = json.Unmarshal(respA.Body.Bytes(), &orderA)
	if orderA.Total != 1500 {
		t.Fatalf("orderA.Total = %d, want 1500", orderA.Total)
	}

	// Customer B cannot read Customer A's order (403) or list it or delete it (403).
	if res := doAuthRequest(t, handler, http.MethodGet, "/api/orders/"+orderA.ID, tokenB, ""); res.Code != http.StatusForbidden {
		t.Fatalf("cust B get order A status = %d, want 403", res.Code)
	}
	if res := doAuthRequest(t, handler, http.MethodDelete, "/api/orders/"+orderA.ID, tokenB, ""); res.Code != http.StatusForbidden {
		t.Fatalf("cust B delete order A status = %d, want 403", res.Code)
	}
	listB := doAuthRequest(t, handler, http.MethodGet, "/api/orders", tokenB, "")
	if listB.Code != http.StatusOK || strings.Contains(listB.Body.String(), `"id":"`+orderA.ID+`"`) {
		t.Fatalf("cust B list leaked order A: %s", listB.Body.String())
	}

	// Owner Customer A, assigned restaurant, and admin CAN read order A.
	if res := doAuthRequest(t, handler, http.MethodGet, "/api/orders/"+orderA.ID, tokenA, ""); res.Code != http.StatusOK {
		t.Fatalf("cust A get own order status = %d, want 200", res.Code)
	}
	if res := doAuthRequest(t, handler, http.MethodGet, "/api/orders/"+orderA.ID, restToken, ""); res.Code != http.StatusOK {
		t.Fatalf("restaurant get order status = %d, want 200", res.Code)
	}
	if res := doAuthRequest(t, handler, http.MethodGet, "/api/orders/"+orderA.ID, adminToken, ""); res.Code != http.StatusOK {
		t.Fatalf("admin get order status = %d, want 200", res.Code)
	}
}
