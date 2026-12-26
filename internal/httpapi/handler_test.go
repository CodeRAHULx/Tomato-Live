package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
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

	disabled := NewHandlerWithEval(orderRepository, service, false, nil)
	disabledResponse := httptest.NewRecorder()
	disabled.ServeHTTP(disabledResponse, httptest.NewRequest(
		http.MethodPost,
		"/api/eval/actors",
		strings.NewReader(`{"riders":1,"restaurants":1,"customers":1,"near":{"lat":0,"lng":0},"rider_capacity":2}`),
	))
	if disabledResponse.Code != http.StatusNotFound {
		t.Fatalf("disabled eval status = %d, want %d", disabledResponse.Code, http.StatusNotFound)
	}

	enabled := NewHandlerWithEval(orderRepository, service, true, nil)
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
	handler := testHandler()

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

	update := httptest.NewRecorder()
	handler.ServeHTTP(update, httptest.NewRequest(http.MethodPatch, "/orders/1", strings.NewReader(`{"customer":"Bob","status":"ACCEPTED"}`)))
	if update.Code != http.StatusOK {
		t.Fatalf("update status = %d, want %d", update.Code, http.StatusOK)
	}
	if !strings.Contains(update.Body.String(), `"customer":"Bob"`) || !strings.Contains(update.Body.String(), `"status":"ACCEPTED"`) {
		t.Fatalf("update body = %q, want updated order", update.Body.String())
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

	update := httptest.NewRecorder()
	handler.ServeHTTP(update, httptest.NewRequest(http.MethodPatch, "/orders/1", strings.NewReader(`{"status":"DELIVERED"}`)))
	if update.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", update.Code, http.StatusConflict)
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
