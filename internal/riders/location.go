package riders

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	OnlineWindow = 60 * time.Second
	GeoKey       = "riders:geo"
	LastSeenKey  = "riders:last_seen"
)

type Point struct {
	Lat float64
	Lng float64
}

type NearbyRider struct {
	ID       int64
	Distance float64
}

type Store struct {
	client *redis.Client
	clock  func(context.Context) (time.Time, error)
}

func Open(redisURL string) (*Store, error) {
	if redisURL == "" {
		return nil, errors.New("REDIS_URL is required")
	}
	parsed, err := url.Parse(redisURL)
	if err != nil || (parsed.Scheme != "redis" && parsed.Scheme != "rediss") || parsed.Host == "" {
		return nil, errors.New("REDIS_URL must be a valid redis:// or rediss:// URL")
	}
	options, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, err
	}
	if options.PoolSize == 0 || options.PoolSize > 10 {
		options.PoolSize = 10
	}
	options.MinIdleConns = 1
	options.ConnMaxIdleTime = 2 * time.Minute
	client := redis.NewClient(options)
	var errPing error
	for attempt := 0; attempt < 5; attempt++ {
		if errPing = client.Ping(context.Background()).Err(); errPing == nil {
			return &Store{client: client}, nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	_ = client.Close()
	return nil, fmt.Errorf("connect to Redis: %w", errPing)
}

func NewStore(client *redis.Client) *Store {
	return &Store{client: client}
}

func NewStoreWithClock(client *redis.Client, now func(context.Context) (time.Time, error)) *Store {
	return &Store{client: client, clock: now}
}

func (store *Store) Close() error {
	return store.client.Close()
}

func (store *Store) Health(ctx context.Context) error {
	return store.client.Ping(ctx).Err()
}

func (store *Store) StartCleanup(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = store.Cleanup(ctx)
		}
	}
}

func (store *Store) Ping(ctx context.Context, riderID int64, point Point) error {
	now, err := store.now(ctx)
	if err != nil {
		return err
	}
	_, err = store.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.GeoAdd(ctx, GeoKey, &redis.GeoLocation{
			Name:      strconv.FormatInt(riderID, 10),
			Longitude: point.Lng,
			Latitude:  point.Lat,
		})
		pipe.ZAdd(ctx, LastSeenKey, redis.Z{
			Score:  float64(now.UnixMilli()),
			Member: strconv.FormatInt(riderID, 10),
		})
		return nil
	})
	return err
}

func (store *Store) now(ctx context.Context) (time.Time, error) {
	if store.clock != nil {
		return store.clock(ctx)
	}
	return store.client.Time(ctx).Result()
}

func (store *Store) Cleanup(ctx context.Context) (int64, error) {
	now, err := store.now(ctx)
	if err != nil {
		return 0, err
	}
	cutoff := now.Add(-OnlineWindow).UnixMilli()
	stale, err := store.client.ZRangeByScore(ctx, LastSeenKey, &redis.ZRangeBy{
		Min: "-inf",
		Max: strconv.FormatInt(cutoff, 10),
	}).Result()
	if err != nil {
		return 0, err
	}
	if len(stale) == 0 {
		return 0, nil
	}
	members := make([]interface{}, len(stale))
	for index, member := range stale {
		members[index] = member
	}
	removed, err := store.client.ZRem(ctx, LastSeenKey, members...).Result()
	if err != nil {
		return 0, err
	}
	if err := store.client.ZRem(ctx, GeoKey, members...).Err(); err != nil {
		return 0, err
	}
	return removed, nil
}

func (store *Store) Nearest(ctx context.Context, point Point, radiusKm float64, limit int) ([]NearbyRider, error) {
	if radiusKm < 0 {
		return nil, errors.New("radius must be non-negative")
	}
	if limit < 1 {
		return nil, errors.New("limit must be positive")
	}
	now, err := store.now(ctx)
	if err != nil {
		return nil, err
	}
	cutoff := now.Add(-OnlineWindow).UnixMilli()

	locations, err := store.client.GeoRadius(ctx, GeoKey, point.Lng, point.Lat, &redis.GeoRadiusQuery{
		Radius:   radiusKm,
		Unit:     "km",
		Sort:     "ASC",
		WithDist: true,
	}).Result()
	if err != nil {
		return nil, err
	}

	if len(locations) == 0 {
		return []NearbyRider{}, nil
	}
	names := make([]string, len(locations))
	for i, location := range locations {
		names[i] = location.Name
	}
	scores, err := store.client.ZMScore(ctx, LastSeenKey, names...).Result()
	if err != nil {
		return nil, err
	}

	result := make([]NearbyRider, 0, len(locations))
	for i, location := range locations {
		if i >= len(scores) || scores[i] < float64(cutoff) {
			continue
		}
		riderID, err := strconv.ParseInt(location.Name, 10, 64)
		if err != nil {
			continue
		}
		result = append(result, NearbyRider{ID: riderID, Distance: location.Dist})
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Distance < result[j].Distance
	})
	if len(result) > limit {
		result = result[:limit]
	}
	return result, nil
}

// Get returns the current coordinates for an online rider (seen within OnlineWindow).
func (store *Store) Get(ctx context.Context, riderID int64) (Point, bool, error) {
	if riderID < 1 {
		return Point{}, false, nil
	}
	now, err := store.now(ctx)
	if err != nil {
		return Point{}, false, err
	}
	cutoff := now.Add(-OnlineWindow).UnixMilli()
	member := strconv.FormatInt(riderID, 10)

	lastSeen, err := store.client.ZScore(ctx, LastSeenKey, member).Result()
	if errors.Is(err, redis.Nil) {
		return Point{}, false, nil
	}
	if err != nil {
		return Point{}, false, err
	}
	if lastSeen < float64(cutoff) {
		return Point{}, false, nil
	}

	positions, err := store.client.GeoPos(ctx, GeoKey, member).Result()
	if err != nil {
		return Point{}, false, err
	}
	if len(positions) == 0 || positions[0] == nil {
		return Point{}, false, nil
	}
	return Point{
		Lat: positions[0].Latitude,
		Lng: positions[0].Longitude,
	}, true, nil
}
