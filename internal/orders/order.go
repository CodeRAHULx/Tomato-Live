package orders

import (
	"errors"
	"fmt"
)

type Status string

const (
	StatusPlaced    Status = "PLACED"
	StatusAccepted  Status = "ACCEPTED"
	StatusReady     Status = "READY"
	StatusPickedUp  Status = "PICKED_UP"
	StatusDelivered Status = "DELIVERED"
	StatusCancelled Status = "CANCELLED"
)

var (
	ErrUnknownStatus     = errors.New("unknown order status")
	ErrInvalidTransition = errors.New("invalid order status transition")
)

func (status Status) Transition(next Status) (Status, error) {
	if !status.isKnown() {
		return status, fmt.Errorf("%w: %q", ErrUnknownStatus, status)
	}
	if !next.isKnown() {
		return status, fmt.Errorf("%w: %q", ErrUnknownStatus, next)
	}

	allowed := false
	switch status {
	case StatusPlaced:
		allowed = next == StatusAccepted || next == StatusCancelled
	case StatusAccepted:
		allowed = next == StatusReady
	case StatusReady:
		allowed = next == StatusPickedUp
	case StatusPickedUp:
		allowed = next == StatusDelivered
	}
	if !allowed {
		return status, fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, status, next)
	}

	return next, nil
}

func (status Status) isKnown() bool {
	switch status {
	case StatusPlaced, StatusAccepted, StatusReady, StatusPickedUp, StatusDelivered, StatusCancelled:
		return true
	default:
		return false
	}
}
