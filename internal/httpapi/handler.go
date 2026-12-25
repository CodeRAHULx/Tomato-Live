package httpapi

import (
	"context"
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

	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
)

const maxOrderRequestBytes = 1 << 20
const defaultOrderPageSize = 50

func NewHandler(repository orders.Repository) http.Handler {
	return NewHandlerWithReadiness(repository, nil)
}

func NewHandlerWithReadiness(repository orders.Repository, readinessCheck func(context.Context) error) http.Handler {
	if repository == nil {
		panic("orders repository is required")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health)
	mux.HandleFunc("GET /readyz", ready(readinessCheck))
	registerOrderRoutes(mux, "/orders", repository)
	registerOrderRoutes(mux, "/api/orders", repository)
	mux.HandleFunc("/", notFound)
	return requestLogging(mux)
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

func registerOrderRoutes(mux *http.ServeMux, path string, repository orders.Repository) {
	mux.HandleFunc("POST "+path, createOrder(repository))
	mux.HandleFunc("GET "+path, listOrders(repository))
	mux.HandleFunc("GET "+path+"/{id}", getOrder(repository))
	mux.HandleFunc("PUT "+path+"/{id}", updateOrder(repository))
	mux.HandleFunc("PATCH "+path+"/{id}", updateOrder(repository))
	mux.HandleFunc("DELETE "+path+"/{id}", deleteOrder(repository))
}

func health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]string{"status": "ok"}); err != nil {
		log.Printf("encode health response: %v", err)
	}
}

func notFound(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	if err := json.NewEncoder(w).Encode(map[string]map[string]string{
		"error": {
			"code":    "not_found",
			"message": "route not found",
		},
	}); err != nil {
		log.Printf("encode not-found response: %v", err)
	}
}

type orderRequest struct {
	Customer     string        `json:"customer"`
	CustomerName string        `json:"customer_name"`
	Status       orders.Status `json:"status"`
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
	decoder := json.NewDecoder(http.MaxBytesReader(nil, r.Body, maxOrderRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return orderRequest{}, err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return orderRequest{}, errors.New("request body must contain one JSON value")
		}
		return orderRequest{}, err
	}
	return request, nil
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

func writeError(w http.ResponseWriter, status int, code string, message string) {
	writeJSON(w, status, map[string]map[string]string{
		"error": {
			"code":    code,
			"message": message,
		},
	})
}
