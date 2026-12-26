package riders

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestNearestFirstRadiusOfflineAndBackOnline(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	store := NewStoreWithClock(client, func(context.Context) (time.Time, error) {
		return now, nil
	})

	if err := store.Ping(context.Background(), 10, Point{Lat: 12.0, Lng: 77.0}); err != nil {
		t.Fatalf("ping rider 10: %v", err)
	}
	if err := store.Ping(context.Background(), 11, Point{Lat: 12.01, Lng: 77.01}); err != nil {
		t.Fatalf("ping rider 11: %v", err)
	}

	near, err := store.Nearest(context.Background(), Point{Lat: 12.0, Lng: 77.0}, 10, 1)
	if err != nil {
		t.Fatalf("nearest: %v", err)
	}
	if len(near) != 1 || near[0].ID != 10 {
		t.Fatalf("nearest riders = %+v, want rider 10 first", near)
	}

	limited, err := store.Nearest(context.Background(), Point{Lat: 12.0, Lng: 77.0}, 0.5, 10)
	if err != nil {
		t.Fatalf("radius search: %v", err)
	}
	if len(limited) != 1 || limited[0].ID != 10 {
		t.Fatalf("radius riders = %+v, want only rider 10", limited)
	}

	now = now.Add(61 * time.Second)
	offline, err := store.Nearest(context.Background(), Point{Lat: 12.0, Lng: 77.0}, 10, 10)
	if err != nil {
		t.Fatalf("offline search: %v", err)
	}
	if len(offline) != 0 {
		t.Fatalf("offline riders = %+v, want none before cleanup", offline)
	}
	if removed, err := store.Cleanup(context.Background()); err != nil || removed != 2 {
		t.Fatalf("cleanup = (%d, %v), want (2, nil)", removed, err)
	}

	now = now.Add(time.Second)
	if err := store.Ping(context.Background(), 11, Point{Lat: 12.0, Lng: 77.0}); err != nil {
		t.Fatalf("back-online ping: %v", err)
	}
	backOnline, err := store.Nearest(context.Background(), Point{Lat: 12.0, Lng: 77.0}, 10, 10)
	if err != nil {
		t.Fatalf("back-online search: %v", err)
	}
	if len(backOnline) != 1 || backOnline[0].ID != 11 {
		t.Fatalf("back-online riders = %+v, want rider 11", backOnline)
	}

	if pt, found, err := store.Get(context.Background(), 11); err != nil || !found || pt.Lat < 11.99 || pt.Lat > 12.01 {
		t.Fatalf("Get(11) = (%+v, %t, %v), want found near (12.0, 77.0)", pt, found, err)
	}
	if _, found, err := store.Get(context.Background(), 999); err != nil || found {
		t.Fatalf("Get(999) = (%t, %v), want not found", found, err)
	}
	now = now.Add(61 * time.Second)
	if _, found, err := store.Get(context.Background(), 11); err != nil || found {
		t.Fatalf("stale Get(11) = (%t, %v), want not found", found, err)
	}
}

func TestRealRedisNearestAndCleanup(t *testing.T) {
	redisURL := os.Getenv("REDIS_TEST_URL")
	if redisURL == "" {
		t.Skip("REDIS_TEST_URL is not configured")
	}
	store, err := Open(redisURL)
	if err != nil {
		t.Fatalf("open real Redis: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ctx := context.Background()
	prefix := strconv.FormatInt(time.Now().UnixNano(), 10)
	riderIDs := []int64{
		900000000000 + int64(len(prefix)),
		900000000001 + int64(len(prefix)),
	}
	for _, riderID := range riderIDs {
		if err := store.Ping(ctx, riderID, Point{Lat: 12.9716, Lng: 77.5946}); err != nil {
			t.Fatalf("ping rider %d in real Redis: %v", riderID, err)
		}
		t.Cleanup(func() {
			_ = store.client.ZRem(ctx, LastSeenKey, strconv.FormatInt(riderID, 10)).Err()
			_ = store.client.ZRem(ctx, GeoKey, strconv.FormatInt(riderID, 10)).Err()
		})
	}

	near, err := store.Nearest(ctx, Point{Lat: 12.9716, Lng: 77.5946}, 1, 10)
	if err != nil {
		t.Fatalf("nearest real Redis: %v", err)
	}
	if len(near) != 2 {
		t.Fatalf("real Redis rider count = %d, want 2", len(near))
	}
}
