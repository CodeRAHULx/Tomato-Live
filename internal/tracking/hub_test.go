package tracking

import (
	"testing"

	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
)

func TestHubSlowClientAndCleanup(t *testing.T) {
	hub := NewHub()
	if hub.HasSubscribers() {
		t.Fatalf("expected HasSubscribers() == false initially")
	}
	slowCh, slowUnsub := hub.Subscribe("1")
	fastCh, fastUnsub := hub.Subscribe("1")
	defer slowUnsub()

	if !hub.HasSubscribers() {
		t.Fatalf("expected HasSubscribers() == true with active subscribers")
	}
	if count := hub.SubscriberCount("1"); count != 2 {
		t.Fatalf("subscriber count = %d, want 2", count)
	}

	// Fill slowCh buffer and overflow without blocking fastCh.
	for i := 0; i < defaultBufferSize+10; i++ {
		hub.Publish("1", Event{Type: "location", OrderID: "1", Status: orders.StatusPickedUp})
	}
	if len(slowCh) != defaultBufferSize || len(fastCh) != defaultBufferSize {
		t.Fatalf("buffer lengths = (%d, %d), want (%d, %d)", len(slowCh), len(fastCh), defaultBufferSize, defaultBufferSize)
	}

	fastUnsub()
	if count := hub.SubscriberCount("1"); count != 1 {
		t.Fatalf("subscriber count after unsub = %d, want 1", count)
	}
	slowUnsub()
	if count := hub.SubscriberCount("1"); count != 0 {
		t.Fatalf("subscriber count after all unsub = %d, want 0", count)
	}
}

func TestComputeETA(t *testing.T) {
	riderPt := &riders.Point{Lat: 12.9716, Lng: 77.5946}
	restPt := &riders.Point{Lat: 12.9816, Lng: 77.5946}
	delivPt := &riders.Point{Lat: 12.9916, Lng: 77.5946}

	// No rider location -> nil
	if eta, etaType := ComputeETA(orders.StatusReady, nil, restPt, delivPt); eta != nil || etaType != nil {
		t.Fatalf("missing rider eta = (%v, %v), want (nil, nil)", eta, etaType)
	}

	// Before pickup with delivery coords -> rider -> restaurant -> customer ("delivery")
	eta, etaType := ComputeETA(orders.StatusReady, riderPt, restPt, delivPt)
	if eta == nil || etaType == nil || *etaType != "delivery" || *eta <= 0 {
		t.Fatalf("before pickup with delivery eta = (%v, %v)", eta, etaType)
	}

	// Before pickup without delivery coords -> rider -> restaurant ("pickup")
	pickupETA, pickupType := ComputeETA(orders.StatusReady, riderPt, restPt, nil)
	if pickupETA == nil || pickupType == nil || *pickupType != "pickup" || *pickupETA <= 0 || *pickupETA >= *eta {
		t.Fatalf("pickup eta = (%v, %v), full eta = %d", pickupETA, pickupType, *eta)
	}

	// After pickup with delivery coords -> rider -> customer ("delivery")
	afterETA, afterType := ComputeETA(orders.StatusPickedUp, riderPt, restPt, delivPt)
	if afterETA == nil || afterType == nil || *afterType != "delivery" || *afterETA <= 0 {
		t.Fatalf("after pickup eta = (%v, %v)", afterETA, afterType)
	}

	// After pickup without delivery coords -> nil (never invent a location)
	if noDelivETA, noDelivType := ComputeETA(orders.StatusPickedUp, riderPt, restPt, nil); noDelivETA != nil || noDelivType != nil {
		t.Fatalf("after pickup without delivery eta = (%v, %v), want (nil, nil)", noDelivETA, noDelivType)
	}

	// Terminal statuses -> nil
	if termETA, _ := ComputeETA(orders.StatusDelivered, riderPt, restPt, delivPt); termETA != nil {
		t.Fatalf("delivered eta = %v, want nil", *termETA)
	}
	if termETA, _ := ComputeETA(orders.StatusCancelled, riderPt, restPt, delivPt); termETA != nil {
		t.Fatalf("cancelled eta = %v, want nil", *termETA)
	}
}
