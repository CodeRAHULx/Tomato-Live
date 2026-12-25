package orders

import (
	"context"
	"errors"
	"testing"
)

func TestTransitionRules(t *testing.T) {
	tests := []struct {
		name    string
		current Status
		next    Status
		want    Status
		wantErr error
	}{
		{"placed to accepted", StatusPlaced, StatusAccepted, StatusAccepted, nil},
		{"placed to cancelled", StatusPlaced, StatusCancelled, StatusCancelled, nil},
		{"accepted to ready", StatusAccepted, StatusReady, StatusReady, nil},
		{"ready to picked up", StatusReady, StatusPickedUp, StatusPickedUp, nil},
		{"picked up to delivered", StatusPickedUp, StatusDelivered, StatusDelivered, nil},
		{"cannot skip accepted", StatusPlaced, StatusReady, StatusPlaced, ErrInvalidTransition},
		{"cannot cancel after placed", StatusAccepted, StatusCancelled, StatusAccepted, ErrInvalidTransition},
		{"cannot cancel when ready", StatusReady, StatusCancelled, StatusReady, ErrInvalidTransition},
		{"delivered is terminal", StatusDelivered, StatusCancelled, StatusDelivered, ErrInvalidTransition},
		{"cancelled is terminal", StatusCancelled, StatusAccepted, StatusCancelled, ErrInvalidTransition},
		{"unknown current status", Status("UNKNOWN"), StatusAccepted, Status("UNKNOWN"), ErrUnknownStatus},
		{"unknown next status", StatusPlaced, Status("UNKNOWN"), StatusPlaced, ErrUnknownStatus},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := test.current.Transition(test.next)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if got != test.want {
				t.Errorf("status = %q, want %q", got, test.want)
			}
		})
	}
}

func TestOrderValidate(t *testing.T) {
	validOrder := Order{
		ID:       "order-1",
		Customer: "Alice",
		Status:   StatusPlaced,
	}
	tests := []struct {
		name    string
		order   Order
		wantErr error
	}{
		{"valid order", validOrder, nil},
		{"missing id", Order{Customer: "Alice", Status: StatusPlaced}, ErrInvalidOrder},
		{"missing customer", Order{ID: "order-1", Status: StatusPlaced}, ErrInvalidOrder},
		{"blank customer", Order{ID: "order-1", Customer: " ", Status: StatusPlaced}, ErrInvalidOrder},
		{"customer name accepted", Order{ID: "order-1", CustomerName: "Alice", Status: StatusPlaced}, nil},
		{"unknown status", Order{ID: "order-1", Customer: "Alice", Status: "UNKNOWN"}, ErrUnknownStatus},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.order.Validate()
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestRepositoryRejectsInvalidOrder(t *testing.T) {
	repository := NewInMemoryRepository()

	if _, err := repository.Create(context.Background(), Order{}); !errors.Is(err, ErrInvalidOrder) {
		t.Fatalf("create error = %v, want %v", err, ErrInvalidOrder)
	}

	order, err := repository.Create(context.Background(), Order{Customer: "Alice"})
	if err != nil {
		t.Fatalf("create valid order: %v", err)
	}
	if order.ID != "1" {
		t.Fatalf("id = %q, want %q after rejected order", order.ID, "1")
	}
}

func TestRepositoryRejectsStaleUpdate(t *testing.T) {
	repository := NewInMemoryRepository()
	ctx := context.Background()
	created, err := repository.Create(ctx, Order{Customer: "Alice"})
	if err != nil {
		t.Fatalf("create order: %v", err)
	}

	accepted := created
	accepted.Status = StatusAccepted
	if _, err := repository.Update(ctx, accepted, StatusPlaced); err != nil {
		t.Fatalf("update order: %v", err)
	}

	cancelled := created
	cancelled.Status = StatusCancelled
	if _, err := repository.Update(ctx, cancelled, StatusPlaced); !errors.Is(err, ErrOrderConflict) {
		t.Fatalf("stale update error = %v, want %v", err, ErrOrderConflict)
	}
}
