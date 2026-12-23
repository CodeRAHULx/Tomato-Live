package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealth(t *testing.T) {
	response := httptest.NewRecorder()
	NewHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))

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

func TestNotFoundUsesJSONError(t *testing.T) {
	response := httptest.NewRecorder()
	NewHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/missing", nil))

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
	handler := NewHandler()

	create := httptest.NewRecorder()
	handler.ServeHTTP(create, httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer":"Alice"}`)))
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
	handler := NewHandler()

	create := httptest.NewRecorder()
	handler.ServeHTTP(create, httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer":"Alice"}`)))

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
			NewHandler().ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(test.body)))

			if response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d; body = %q", response.Code, http.StatusBadRequest, response.Body.String())
			}
		})
	}
}
