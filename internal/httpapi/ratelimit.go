package httpapi

import (
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type rateBucket struct {
	count   int
	resetAt time.Time
}

// RateLimiter enforces a fixed-window request limit per key.
type RateLimiter struct {
	mu      sync.Mutex
	limit   int
	window  time.Duration
	clock   func() time.Time
	buckets map[string]rateBucket
}

func NewRateLimiter(limit int, window time.Duration, clock func() time.Time) *RateLimiter {
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	if window <= 0 {
		window = time.Minute
	}
	return &RateLimiter{
		limit:   limit,
		window:  window,
		clock:   clock,
		buckets: make(map[string]rateBucket),
	}
}

func (limiter *RateLimiter) Allow(key string) (bool, int) {
	if limiter == nil || limiter.limit <= 0 {
		return true, 0
	}
	now := limiter.clock().UTC()

	limiter.mu.Lock()
	defer limiter.mu.Unlock()

	if len(limiter.buckets) > 10000 {
		for k, b := range limiter.buckets {
			if !now.Before(b.resetAt) {
				delete(limiter.buckets, k)
			}
		}
	}

	bucket, exists := limiter.buckets[key]
	if !exists || !now.Before(bucket.resetAt) {
		limiter.buckets[key] = rateBucket{
			count:   1,
			resetAt: now.Add(limiter.window),
		}
		return true, 0
	}

	if bucket.count < limiter.limit {
		bucket.count++
		limiter.buckets[key] = bucket
		return true, 0
	}

	retryAfter := int(math.Ceil(bucket.resetAt.Sub(now).Seconds()))
	if retryAfter < 1 {
		retryAfter = 1
	}
	return false, retryAfter
}

func rateLimitByIP(limiter *RateLimiter, scope string, next http.Handler) http.Handler {
	if limiter == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		allowed, retryAfter := limiter.Allow(scope + ":" + clientIP(r))
		if !allowed {
			writeRateLimited(w, retryAfter)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func rateLimitByUser(limiter *RateLimiter, scope string, next http.Handler) http.Handler {
	if limiter == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := PrincipalFromContext(r.Context())
		if !ok {
			next.ServeHTTP(w, r)
			return
		}
		allowed, retryAfter := limiter.Allow(scope + ":" + strconv.FormatInt(principal.UserID, 10))
		if !allowed {
			writeRateLimited(w, retryAfter)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeRateLimited(w http.ResponseWriter, retryAfter int) {
	w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded; retry later")
}

func clientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first, _, _ := strings.Cut(xff, ",")
		first = strings.TrimSpace(first)
		if net.ParseIP(first) != nil {
			return first
		}
	}
	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		if net.ParseIP(xri) != nil {
			return xri
		}
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	if r.RemoteAddr != "" {
		return r.RemoteAddr
	}
	return "unknown"
}
