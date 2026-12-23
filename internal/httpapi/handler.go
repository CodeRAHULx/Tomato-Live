package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"

	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
)

const maxOrderRequestBytes = 1 << 20

func NewHandler(repositories ...orders.Repository) http.Handler {
	mux := http.NewServeMux()
	repository := orders.Repository(orders.NewInMemoryRepository())
	if len(repositories) > 0 && repositories[0] != nil {
		repository = repositories[0]
	}

	mux.HandleFunc("GET /healthz", health)
	registerOrderRoutes(mux, "/orders", repository)
	registerOrderRoutes(mux, "/api/orders", repository)
	mux.HandleFunc("/", notFound)
	return mux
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

		order, _, err := repository.CreateIdempotent(r.Header.Get("Idempotency-Key"), orders.Order{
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
		result, err := repository.List()
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not list orders")
			return
		}
		writeJSON(w, http.StatusOK, result)
	}
}

func getOrder(repository orders.Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		order, err := repository.Get(r.PathValue("id"))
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
		order, err := repository.Get(id)
		if errors.Is(err, orders.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "order not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not get order")
			return
		}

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

		order, err = repository.Update(order)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not update order")
			return
		}
		writeJSON(w, http.StatusOK, order)
	}
}

func deleteOrder(repository orders.Repository) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := repository.Delete(r.PathValue("id")); errors.Is(err, orders.ErrNotFound) {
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
