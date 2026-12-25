package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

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
