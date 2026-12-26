package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type evalActorsRequest struct {
	Riders        int        `json:"riders"`
	Restaurants   int        `json:"restaurants"`
	Customers     int        `json:"customers"`
	Near          evalCoords `json:"near"`
	RiderCapacity int        `json:"rider_capacity"`
}

type evalCoords struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

type evalActorsResponse struct {
	Riders []struct {
		ID       int64  `json:"id"`
		Token    string `json:"token"`
		Capacity int    `json:"capacity"`
	} `json:"riders"`
	Restaurants []struct {
		ID    int64  `json:"id"`
		Token string `json:"token"`
	} `json:"restaurants"`
	Customers []struct {
		ID    int64  `json:"id"`
		Token string `json:"token"`
	} `json:"customers"`
}

type orderResponse struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	RiderID *int64 `json:"rider_id"`
	Total   int    `json:"total"`
}

type offersResponse struct {
	Offers []struct {
		OfferID string `json:"offer_id"`
		OrderID string `json:"order_id"`
	} `json:"offers"`
}

type simConfig struct {
	BaseURL       string
	WebhookSecret string
	Riders        int
	Orders        int
	Restaurants   int
	Customers     int
	RiderCapacity int
	OrderRate     int
	PingInterval  time.Duration
	PollInterval  time.Duration
	Spread        time.Duration
	Duration      time.Duration
	CenterLat     float64
	CenterLng     float64
}

type simMetrics struct {
	ordersCreated      atomic.Int64
	ordersPaid         atomic.Int64
	ordersAccepted     atomic.Int64
	ordersReady        atomic.Int64
	offersAccepted     atomic.Int64
	ordersPickedUp     atomic.Int64
	ordersDelivered    atomic.Int64
	locationPings      atomic.Int64
	httpErrors         atomic.Int64
	doubleAssignments  atomic.Int64
	capacityViolations atomic.Int64

	mu              sync.Mutex
	readyAt         map[string]time.Time
	assignLatencies []time.Duration
	orderRiders     map[string]int64
	riderActive     map[int64]int
}

func main() {
	cfg := parseFlags()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	ctx, timeoutCancel := context.WithTimeout(ctx, cfg.Duration)
	defer timeoutCancel()

	client := &http.Client{
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	log.Printf("starting G2 simulator: base_url=%s riders=%d orders=%d capacity=%d ping_interval=%s poll_interval=%s spread=%s",
		cfg.BaseURL, cfg.Riders, cfg.Orders, cfg.RiderCapacity, cfg.PingInterval, cfg.PollInterval, cfg.Spread)

	actors, err := createActors(ctx, client, cfg)
	if err != nil {
		log.Fatalf("create eval actors: %v", err)
	}
	log.Printf("created actors: riders=%d restaurants=%d customers=%d",
		len(actors.Riders), len(actors.Restaurants), len(actors.Customers))

	metrics := &simMetrics{
		readyAt:     make(map[string]time.Time, cfg.Orders),
		orderRiders: make(map[string]int64, cfg.Orders),
		riderActive: make(map[int64]int, len(actors.Riders)),
	}

	simCtx, stopRiders := context.WithCancel(ctx)
	var riderWG sync.WaitGroup
	for idx, rider := range actors.Riders {
		riderWG.Add(1)
		go func(i int, riderID int64, token string, capacity int) {
			defer riderWG.Done()
			runRiderLoop(simCtx, client, cfg, metrics, i, riderID, token, capacity)
		}(idx, rider.ID, rider.Token, rider.Capacity)
	}

	// Allow initial rider location pings so Redis GEO has all riders online.
	select {
	case <-time.After(800 * time.Millisecond):
	case <-ctx.Done():
	}

	startTime := time.Now()
	createAndReadyOrders(ctx, client, cfg, actors, metrics)

	// Wait until all orders are delivered or context expires.
	waitForDeliveries(ctx, metrics, int64(cfg.Orders))
	elapsed := time.Since(startTime)

	stopRiders()
	riderWG.Wait()

	printSummary(cfg, metrics, elapsed)

	if metrics.ordersCreated.Load() != int64(cfg.Orders) ||
		metrics.doubleAssignments.Load() > 0 ||
		metrics.capacityViolations.Load() > 0 ||
		metrics.ordersDelivered.Load() == 0 {
		os.Exit(1)
	}
}

func parseFlags() simConfig {
	defaultBase := strings.TrimSpace(os.Getenv("SIMULATOR_BASE_URL"))
	if defaultBase == "" {
		defaultBase = "http://localhost:8080"
	}
	defaultSecret := strings.TrimSpace(os.Getenv("PAYMENT_WEBHOOK_SECRET"))

	var cfg simConfig
	flag.StringVar(&cfg.BaseURL, "base-url", defaultBase, "Tomato Live API base URL")
	flag.StringVar(&cfg.WebhookSecret, "webhook-secret", defaultSecret, "Payment webhook HMAC secret (or set PAYMENT_WEBHOOK_SECRET)")
	flag.IntVar(&cfg.Riders, "riders", 100, "Number of moving riders to simulate")
	flag.IntVar(&cfg.Orders, "orders", 200, "Number of orders to create and dispatch")
	flag.IntVar(&cfg.Restaurants, "restaurants", 4, "Number of restaurants")
	flag.IntVar(&cfg.Customers, "customers", 20, "Number of customers")
	flag.IntVar(&cfg.RiderCapacity, "rider-capacity", 3, "Capacity per rider")
	flag.IntVar(&cfg.OrderRate, "order-concurrency", 12, "Concurrent order creation workers")
	flag.DurationVar(&cfg.PingInterval, "ping-interval", 5*time.Second, "Rider location ping interval")
	flag.DurationVar(&cfg.PollInterval, "poll-interval", 750*time.Millisecond, "Rider offer poll interval")
	flag.DurationVar(&cfg.Spread, "spread", 0, "Optional window over which to pace order creation (e.g. 75s)")
	flag.DurationVar(&cfg.Duration, "duration", 90*time.Second, "Max simulation duration")
	flag.Float64Var(&cfg.CenterLat, "lat", 26.8467, "City center latitude")
	flag.Float64Var(&cfg.CenterLng, "lng", 80.9462, "City center longitude")
	flag.Parse()

	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if strings.TrimSpace(cfg.WebhookSecret) == "" {
		log.Fatal("PAYMENT_WEBHOOK_SECRET or -webhook-secret is required")
	}
	return cfg
}

func createActors(ctx context.Context, client *http.Client, cfg simConfig) (evalActorsResponse, error) {
	reqBody := evalActorsRequest{
		Riders:        cfg.Riders,
		Restaurants:   cfg.Restaurants,
		Customers:     cfg.Customers,
		Near:          evalCoords{Lat: cfg.CenterLat, Lng: cfg.CenterLng},
		RiderCapacity: cfg.RiderCapacity,
	}
	var resp evalActorsResponse
	status, err := doJSON(ctx, client, http.MethodPost, cfg.BaseURL+"/api/eval/actors", "", nil, reqBody, &resp)
	if err != nil {
		return resp, err
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return resp, fmt.Errorf("unexpected status %d from /api/eval/actors", status)
	}
	return resp, nil
}

func runRiderLoop(
	ctx context.Context,
	client *http.Client,
	cfg simConfig,
	metrics *simMetrics,
	idx int,
	riderID int64,
	token string,
	capacity int,
) {
	angle := float64(idx) * 2.39996
	radiusDeg := 0.004 + float64(idx%10)*0.0012
	baseLat := cfg.CenterLat + radiusDeg*math.Cos(angle)
	baseLng := cfg.CenterLng + radiusDeg*math.Sin(angle)

	sendPing := func(step int) {
		lat := baseLat + 0.0003*math.Sin(float64(step)*0.4+angle)
		lng := baseLng + 0.0003*math.Cos(float64(step)*0.4+angle)
		status, err := doJSON(ctx, client, http.MethodPost,
			fmt.Sprintf("%s/api/riders/%d/location", cfg.BaseURL, riderID),
			token, nil, map[string]float64{"lat": lat, "lng": lng}, nil)
		if err == nil && status == http.StatusOK {
			metrics.locationPings.Add(1)
		} else if ctx.Err() == nil {
			metrics.httpErrors.Add(1)
		}
	}

	step := 0
	sendPing(step)

	// Stagger initial poll/ping phase per rider to avoid thundering-herd spikes.
	jitter := time.Duration(idx%10) * (cfg.PollInterval / 10)
	if jitter > 0 {
		select {
		case <-time.After(jitter):
		case <-ctx.Done():
			return
		}
	}

	pingTicker := time.NewTicker(cfg.PingInterval)
	defer pingTicker.Stop()
	pollTicker := time.NewTicker(cfg.PollInterval)
	defer pollTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-pingTicker.C:
			step++
			sendPing(step)
		case <-pollTicker.C:
			var offers offersResponse
			status, err := doJSON(ctx, client, http.MethodGet,
				fmt.Sprintf("%s/api/riders/%d/offers", cfg.BaseURL, riderID),
				token, nil, nil, &offers)
			if err != nil || status != http.StatusOK {
				continue
			}
			for _, offer := range offers.Offers {
				var acceptResp struct {
					Order orderResponse `json:"order"`
				}
				acceptStatus, acceptErr := doJSON(ctx, client, http.MethodPost,
					fmt.Sprintf("%s/api/riders/%d/offers/%s/accept", cfg.BaseURL, riderID, offer.OfferID),
					token, nil, nil, &acceptResp)
				if acceptErr != nil || acceptStatus != http.StatusOK {
					continue
				}
				metrics.offersAccepted.Add(1)
				recordAccept(metrics, offer.OrderID, riderID, capacity)

				// Complete pickup and delivery shortly after accepting so rider capacity frees up.
				go completeDelivery(ctx, client, cfg, metrics, offer.OrderID, riderID, token)
			}
		}
	}
}

func recordAccept(metrics *simMetrics, orderID string, riderID int64, capacity int) {
	now := time.Now()
	metrics.mu.Lock()
	defer metrics.mu.Unlock()

	if prev, exists := metrics.orderRiders[orderID]; exists && prev != riderID {
		metrics.doubleAssignments.Add(1)
	} else {
		metrics.orderRiders[orderID] = riderID
	}

	metrics.riderActive[riderID]++
	if metrics.riderActive[riderID] > capacity {
		metrics.capacityViolations.Add(1)
	}

	if readyTime, ok := metrics.readyAt[orderID]; ok {
		metrics.assignLatencies = append(metrics.assignLatencies, now.Sub(readyTime))
		delete(metrics.readyAt, orderID)
	}
}

func completeDelivery(
	ctx context.Context,
	client *http.Client,
	cfg simConfig,
	metrics *simMetrics,
	orderID string,
	riderID int64,
	token string,
) {
	select {
	case <-time.After(120 * time.Millisecond):
	case <-ctx.Done():
		return
	}

	status, err := doJSON(ctx, client, http.MethodPost,
		fmt.Sprintf("%s/api/orders/%s/status", cfg.BaseURL, orderID),
		token, nil, map[string]string{"status": "PICKED_UP"}, nil)
	if err == nil && status == http.StatusOK {
		metrics.ordersPickedUp.Add(1)
	}

	select {
	case <-time.After(150 * time.Millisecond):
	case <-ctx.Done():
		return
	}

	status, err = doJSON(ctx, client, http.MethodPost,
		fmt.Sprintf("%s/api/orders/%s/status", cfg.BaseURL, orderID),
		token, nil, map[string]string{"status": "DELIVERED"}, nil)
	if err == nil && status == http.StatusOK {
		metrics.ordersDelivered.Add(1)
		metrics.mu.Lock()
		if metrics.riderActive[riderID] > 0 {
			metrics.riderActive[riderID]--
		}
		metrics.mu.Unlock()
	}
}

func createAndReadyOrders(
	ctx context.Context,
	client *http.Client,
	cfg simConfig,
	actors evalActorsResponse,
	metrics *simMetrics,
) {
	jobs := make(chan int, cfg.Orders)
	go func() {
		defer close(jobs)
		if cfg.Spread <= 0 || cfg.Orders <= 1 {
			for i := 0; i < cfg.Orders; i++ {
				jobs <- i
			}
			return
		}
		interval := cfg.Spread / time.Duration(cfg.Orders)
		if interval < time.Millisecond {
			interval = time.Millisecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for i := 0; i < cfg.Orders; i++ {
			select {
			case jobs <- i:
			case <-ctx.Done():
				return
			}
			if i+1 < cfg.Orders {
				select {
				case <-ticker.C:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	workers := cfg.OrderRate
	if workers < 1 {
		workers = 1
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				if ctx.Err() != nil {
					return
				}
				cust := actors.Customers[i%len(actors.Customers)]
				rest := actors.Restaurants[i%len(actors.Restaurants)]
				total := 250 + (i%5)*50
				delLat := cfg.CenterLat + float64((i%9)-4)*0.002
				delLng := cfg.CenterLng + float64(((i/9)%9)-4)*0.002

				var created orderResponse
				idemKey := fmt.Sprintf("sim-order-%d-%d", time.Now().UnixNano(), i)
				status, err := doJSON(ctx, client, http.MethodPost, cfg.BaseURL+"/api/orders",
					cust.Token, map[string]string{"Idempotency-Key": idemKey},
					map[string]any{
						"customer":      fmt.Sprintf("sim-customer-%d", cust.ID),
						"restaurant_id": rest.ID,
						"delivery_lat":  delLat,
						"delivery_lng":  delLng,
						"total":         total,
					}, &created)
				if err != nil || status != http.StatusCreated {
					metrics.httpErrors.Add(1)
					continue
				}
				metrics.ordersCreated.Add(1)

				if err := sendSignedWebhook(ctx, client, cfg, created.ID, total, i); err != nil {
					metrics.httpErrors.Add(1)
					continue
				}
				metrics.ordersPaid.Add(1)

				status, err = doJSON(ctx, client, http.MethodPost,
					fmt.Sprintf("%s/api/orders/%s/status", cfg.BaseURL, created.ID),
					rest.Token, nil, map[string]string{"status": "ACCEPTED"}, nil)
				if err != nil || status != http.StatusOK {
					metrics.httpErrors.Add(1)
					continue
				}
				metrics.ordersAccepted.Add(1)

				metrics.mu.Lock()
				metrics.readyAt[created.ID] = time.Now()
				metrics.mu.Unlock()

				status, err = doJSON(ctx, client, http.MethodPost,
					fmt.Sprintf("%s/api/orders/%s/status", cfg.BaseURL, created.ID),
					rest.Token, nil, map[string]string{"status": "READY"}, nil)
				if err != nil || status != http.StatusOK {
					metrics.httpErrors.Add(1)
					continue
				}
				metrics.ordersReady.Add(1)
			}
		}()
	}
	wg.Wait()
}

func sendSignedWebhook(ctx context.Context, client *http.Client, cfg simConfig, orderID string, amount, idx int) error {
	payload := map[string]any{
		"id":   fmt.Sprintf("sim_evt_%d_%d", time.Now().UnixNano(), idx),
		"type": "payment.succeeded",
		"data": map[string]any{
			"order_id": orderID,
			"amount":   amount,
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	mac := hmac.New(sha256.New, []byte(cfg.WebhookSecret))
	mac.Write([]byte(ts))
	mac.Write([]byte("."))
	mac.Write(raw)
	sig := fmt.Sprintf("t=%s,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.BaseURL+"/api/payments/webhook", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", sig)

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("webhook status %d", resp.StatusCode)
	}
	return nil
}

func waitForDeliveries(ctx context.Context, metrics *simMetrics, target int64) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		if metrics.ordersDelivered.Load() >= target {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func doJSON(
	ctx context.Context,
	client *http.Client,
	method string,
	url string,
	bearerToken string,
	headers map[string]string,
	body any,
	out any,
) (int, error) {
	var bodyReader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, err
	}
	if out != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 && len(rawResp) > 0 {
		if err := json.Unmarshal(rawResp, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

func printSummary(cfg simConfig, metrics *simMetrics, elapsed time.Duration) {
	metrics.mu.Lock()
	lats := append([]time.Duration(nil), metrics.assignLatencies...)
	metrics.mu.Unlock()
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })

	var p50, p95, maxLat time.Duration
	if len(lats) > 0 {
		p50 = lats[len(lats)/2]
		p95Idx := int(float64(len(lats)-1) * 0.95)
		p95 = lats[p95Idx]
		maxLat = lats[len(lats)-1]
	}

	fmt.Printf("\n=== G2 Simulator Summary ===\n")
	fmt.Printf("base_url=%s elapsed=%s\n", cfg.BaseURL, elapsed.Round(time.Millisecond))
	fmt.Printf("orders: created=%d paid=%d accepted=%d ready=%d picked_up=%d delivered=%d\n",
		metrics.ordersCreated.Load(),
		metrics.ordersPaid.Load(),
		metrics.ordersAccepted.Load(),
		metrics.ordersReady.Load(),
		metrics.ordersPickedUp.Load(),
		metrics.ordersDelivered.Load(),
	)
	fmt.Printf("riders: count=%d capacity=%d location_pings=%d offers_accepted=%d\n",
		cfg.Riders, cfg.RiderCapacity, metrics.locationPings.Load(), metrics.offersAccepted.Load())
	fmt.Printf("safety: double_assignments=%d capacity_violations=%d http_errors=%d\n",
		metrics.doubleAssignments.Load(), metrics.capacityViolations.Load(), metrics.httpErrors.Load())
	fmt.Printf("ready_to_accept_latency: samples=%d median=%s p95=%s max=%s\n",
		len(lats), p50.Round(time.Millisecond), p95.Round(time.Millisecond), maxLat.Round(time.Millisecond))
}
