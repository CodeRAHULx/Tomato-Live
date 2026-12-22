package orders

import (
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
