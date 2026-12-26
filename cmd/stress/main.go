package main

import (
	"bufio"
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
	"math/rand"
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

type Config struct {
	BaseURL       string
	WebhookSecret string
	Users         int
	Duration      time.Duration
	CustomerPct   int
	RestaurantPct int
	RiderPct      int
	Seed          int64
	ThinkTime     time.Duration
	RunID         string
	ReportPath    string
	Mode          string
	RiderCapacity int
	GeminiCap     int
	CenterLat     float64
	CenterLng     float64
}

type Actor struct {
	ID       int64
	Email    string
	Password string
	Role     string
	Token    string
	Capacity int
}

type OrderRecord struct {
	ID           string
	CustomerID   int64
	RestaurantID int64
	Total        int
	Status       string
	Paid         bool
	RiderID      *int64
	CreatedAt    time.Time
	ReadyAt      *time.Time
	DeliveredAt  *time.Time
	Cancelled    bool
}

type EndpointStat struct {
	Count int64   `json:"count"`
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
	MaxMs float64 `json:"max_ms"`
}

type InvariantResult struct {
	Name     string `json:"name"`
	Status   string `json:"status"`
	Evidence string `json:"evidence"`
}

type Report struct {
	RunID           string                  `json:"run_id"`
	Mode            string                  `json:"mode"`
	BaseURL         string                  `json:"base_url"`
	Seed            int64                   `json:"seed"`
	Users           int                     `json:"users"`
	Duration        string                  `json:"duration"`
	Elapsed         string                  `json:"elapsed"`
	ActionCounts    map[string]int64        `json:"action_counts"`
	StatusCounts    map[int]int64           `json:"status_counts"`
	EndpointLatency map[string]EndpointStat `json:"endpoint_latency"`
	DispatchLatency EndpointStat            `json:"dispatch_latency"`
	SSEDelay        EndpointStat            `json:"sse_delay"`
	Invariants      []InvariantResult       `json:"invariants"`
	FirstFailure    string                  `json:"first_failure,omitempty"`
	ExitCode        int                     `json:"exit_code"`
}

type Tracker struct {
	mu               sync.Mutex
	actions          map[string]int64
	statusCodes      map[int]int64
	latencies        map[string][]time.Duration
	dispatchLats     []time.Duration
	sseDelays        []time.Duration
	orders           map[string]*OrderRecord
	orderByIdem      map[string]string
	riderActive      map[int64]int
	riderCap         map[int64]int
	paymentApplied   map[string]int
	lastPingSent     map[int64]time.Time
	doubleAssign     atomic.Int64
	capacityViol     atomic.Int64
	dupIdemOrder     atomic.Int64
	dupPayment       atomic.Int64
	illegalTrans     atomic.Int64
	badErrorFormat   atomic.Int64
	server5xx        atomic.Int64
	lateAcceptNon409 atomic.Int64
	firstFailure     string
	geminiCalls      atomic.Int64
}

func newTracker() *Tracker {
	return &Tracker{
		actions:        make(map[string]int64),
		statusCodes:    make(map[int]int64),
		latencies:      make(map[string][]time.Duration),
		orders:         make(map[string]*OrderRecord),
		orderByIdem:    make(map[string]string),
		riderActive:    make(map[int64]int),
		riderCap:       make(map[int64]int),
		paymentApplied: make(map[string]int),
		lastPingSent:   make(map[int64]time.Time),
	}
}

func (tr *Tracker) recordHTTP(endpoint string, status int, dur time.Duration, rawBody []byte) {
	tr.mu.Lock()
	tr.actions[endpoint]++
	if status > 0 {
		tr.statusCodes[status]++
	}
	tr.latencies[endpoint] = append(tr.latencies[endpoint], dur)
	if status >= 500 {
		tr.server5xx.Add(1)
		if tr.firstFailure == "" {
			tr.firstFailure = fmt.Sprintf("HTTP %d on %s", status, endpoint)
		}
	}
	if status >= 400 && len(rawBody) > 0 {
		var errObj struct {
			Error *struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(rawBody, &errObj) != nil || errObj.Error == nil || errObj.Error.Code == "" || errObj.Error.Message == "" {
			tr.badErrorFormat.Add(1)
			if tr.firstFailure == "" {
				tr.firstFailure = fmt.Sprintf("non-standard error body on %s (status %d)", endpoint, status)
			}
		}
	}
	tr.mu.Unlock()
}

func (tr *Tracker) incAction(name string) {
	tr.mu.Lock()
	tr.actions[name]++
	tr.mu.Unlock()
}

func (tr *Tracker) setFirstFailure(msg string) {
	tr.mu.Lock()
	if tr.firstFailure == "" {
		tr.firstFailure = msg
	}
	tr.mu.Unlock()
}

func main() {
	cfg := parseFlags()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	ctx, timeoutCancel := context.WithTimeout(ctx, cfg.Duration+45*time.Second)
	defer timeoutCancel()

	client := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	tr := newTracker()
	log.Printf("stress starting: run_id=%s mode=%s base_url=%s users=%d duration=%s seed=%d",
		cfg.RunID, cfg.Mode, cfg.BaseURL, cfg.Users, cfg.Duration, cfg.Seed)

	actors, err := provisionActors(ctx, client, cfg, tr)
	if err != nil {
		log.Fatalf("provision actors: %v", err)
	}
	log.Printf("provisioned actors: customers=%d restaurants=%d riders=%d",
		len(actors.Customers), len(actors.Restaurants), len(actors.Riders))

	start := time.Now()
	runCtx, stopRun := context.WithTimeout(ctx, cfg.Duration)
	defer stopRun()

	// Live summary printer every 15s.
	summaryDone := make(chan struct{})
	go func() {
		defer close(summaryDone)
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				tr.printLiveSummary(time.Since(start))
			}
		}
	}()

	var wg sync.WaitGroup
	// Start SSE watcher on sampled orders to measure real ping->SSE delay.
	wg.Add(1)
	go func() {
		defer wg.Done()
		runSSEObserver(runCtx, client, cfg, actors, tr)
	}()

	// Launch one goroutine per virtual user with deterministic seed + random timing.
	userIdx := 0
	for i, c := range actors.Customers {
		idx := userIdx
		userIdx++
		wg.Add(1)
		go func(uIdx, ci int, actor Actor) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(cfg.Seed + int64(uIdx)*7919))
			runCustomerVU(runCtx, client, cfg, actors, actor, ci, rng, tr)
		}(idx, i, c)
	}
	for i, r := range actors.Restaurants {
		idx := userIdx
		userIdx++
		wg.Add(1)
		go func(uIdx, ri int, actor Actor) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(cfg.Seed + int64(uIdx)*7919))
			runRestaurantVU(runCtx, client, cfg, actor, ri, rng, tr)
		}(idx, i, r)
	}
	for i, d := range actors.Riders {
		idx := userIdx
		userIdx++
		wg.Add(1)
		go func(uIdx, di int, actor Actor) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(cfg.Seed + int64(uIdx)*7919))
			runRiderVU(runCtx, client, cfg, actor, di, rng, tr)
		}(idx, i, d)
	}

	<-runCtx.Done()
	wg.Wait()
	<-summaryDone

	elapsed := time.Since(start)
	report := tr.buildReport(cfg, elapsed)
	if cfg.ReportPath != "" {
		raw, _ := json.MarshalIndent(report, "", "  ")
		if err := os.WriteFile(cfg.ReportPath, raw, 0o600); err != nil {
			log.Printf("warning: failed to write report %s: %v", cfg.ReportPath, err)
		} else {
			log.Printf("wrote JSON report to %s", cfg.ReportPath)
		}
	}

	printFinalReport(report)
	if report.ExitCode != 0 {
		os.Exit(report.ExitCode)
	}
}

func parseFlags() Config {
	defaultBase := strings.TrimSpace(os.Getenv("STRESS_BASE_URL"))
	if defaultBase == "" {
		defaultBase = "http://localhost:8080"
	}
	defaultSecret := strings.TrimSpace(os.Getenv("PAYMENT_WEBHOOK_SECRET"))
	defaultUsers := envInt("STRESS_USERS", 100)
	defaultDuration := envDuration("STRESS_DURATION", 3*time.Minute)
	defaultSeed := envInt64("STRESS_SEED", time.Now().UnixNano())
	defaultThink := envDuration("STRESS_THINK_TIME", 300*time.Millisecond)
	defaultRunID := strings.TrimSpace(os.Getenv("STRESS_RUN_ID"))
	if defaultRunID == "" {
		defaultRunID = fmt.Sprintf("r%d", time.Now().Unix())
	}
	defaultReport := strings.TrimSpace(os.Getenv("STRESS_REPORT_PATH"))
	if defaultReport == "" {
		defaultReport = "stress-report.json"
	}

	var cfg Config
	flag.StringVar(&cfg.BaseURL, "base-url", defaultBase, "Target API base URL")
	flag.StringVar(&cfg.WebhookSecret, "webhook-secret", defaultSecret, "Payment webhook secret (or PAYMENT_WEBHOOK_SECRET)")
	flag.IntVar(&cfg.Users, "users", defaultUsers, "Total virtual users")
	flag.DurationVar(&cfg.Duration, "duration", defaultDuration, "Test duration")
	flag.IntVar(&cfg.CustomerPct, "customer-pct", 50, "Percentage of customer VUs")
	flag.IntVar(&cfg.RestaurantPct, "restaurant-pct", 15, "Percentage of restaurant VUs")
	flag.IntVar(&cfg.RiderPct, "rider-pct", 35, "Percentage of rider VUs")
	flag.Int64Var(&cfg.Seed, "seed", defaultSeed, "Random seed")
	flag.DurationVar(&cfg.ThinkTime, "think-time", defaultThink, "Base think time per action")
	flag.StringVar(&cfg.RunID, "run-id", defaultRunID, "Unique run identifier")
	flag.StringVar(&cfg.ReportPath, "report", defaultReport, "Output JSON report path")
	flag.StringVar(&cfg.Mode, "mode", "smoke", "Run mode: smoke, cases, or mix")
	flag.IntVar(&cfg.RiderCapacity, "rider-capacity", 3, "Rider capacity")
	flag.IntVar(&cfg.GeminiCap, "gemini-cap", 10, "Max real Gemini support calls")
	flag.Float64Var(&cfg.CenterLat, "lat", 26.8467, "City center latitude")
	flag.Float64Var(&cfg.CenterLng, "lng", 80.9462, "City center longitude")
	flag.Parse()

	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.WebhookSecret == "" {
		log.Fatal("PAYMENT_WEBHOOK_SECRET or -webhook-secret is required")
	}
	if cfg.Users < 3 {
		cfg.Users = 3
	}
	return cfg
}

type ActorPool struct {
	Customers   []Actor
	Restaurants []Actor
	Riders      []Actor
	mu          sync.Mutex
	ReadyQueue  []string
}

func provisionActors(ctx context.Context, client *http.Client, cfg Config, tr *Tracker) (*ActorPool, error) {
	nCust := (cfg.Users * cfg.CustomerPct) / 100
	nRest := (cfg.Users * cfg.RestaurantPct) / 100
	nRider := cfg.Users - nCust - nRest
	if nCust < 1 {
		nCust = 1
	}
	if nRest < 1 {
		nRest = 1
	}
	if nRider < 1 {
		nRider = 1
	}

	pool := &ActorPool{
		Customers:   make([]Actor, nCust),
		Restaurants: make([]Actor, nRest),
		Riders:      make([]Actor, nRider),
	}

	// Register and login in bounded parallel workers without touching /api/auth/login rate limit?
	// Use /api/eval/actors in chunks <= 400 when available so auth rate limiters are not tripped.
	type evalReq struct {
		Riders      int `json:"riders"`
		Restaurants int `json:"restaurants"`
		Customers   int `json:"customers"`
		Near        struct {
			Lat float64 `json:"lat"`
			Lng float64 `json:"lng"`
		} `json:"near"`
		RiderCapacity int `json:"rider_capacity"`
	}
	type evalResp struct {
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

	cOff, rOff, dOff := 0, 0, 0
	for cOff < nCust || rOff < nRest || dOff < nRider {
		remC := minInt(nCust-cOff, 200)
		remR := minInt(nRest-rOff, 50)
		remD := minInt(nRider-dOff, 150)
		var req evalReq
		req.Customers = remC
		req.Restaurants = remR
		req.Riders = remD
		req.Near.Lat = cfg.CenterLat
		req.Near.Lng = cfg.CenterLng
		req.RiderCapacity = cfg.RiderCapacity

		var resp evalResp
		status, raw, err := doJSON(ctx, client, http.MethodPost, cfg.BaseURL+"/api/eval/actors", "", nil, req)
		tr.recordHTTP("POST /api/eval/actors", status, 0, raw)
		if err != nil || status != http.StatusOK {
			return nil, fmt.Errorf("eval actors status=%d err=%v", status, err)
		}
		if err := json.Unmarshal(raw, &resp); err != nil {
			return nil, err
		}
		for i, c := range resp.Customers {
			pool.Customers[cOff+i] = Actor{ID: c.ID, Role: "customer", Token: c.Token, Email: fmt.Sprintf("stress-%s-cust-%d@example.test", cfg.RunID, cOff+i)}
		}
		for i, r := range resp.Restaurants {
			pool.Restaurants[rOff+i] = Actor{ID: r.ID, Role: "restaurant", Token: r.Token, Email: fmt.Sprintf("stress-%s-rest-%d@example.test", cfg.RunID, rOff+i)}
		}
		for i, d := range resp.Riders {
			pool.Riders[dOff+i] = Actor{ID: d.ID, Role: "rider", Token: d.Token, Capacity: d.Capacity, Email: fmt.Sprintf("stress-%s-rider-%d@example.test", cfg.RunID, dOff+i)}
			tr.mu.Lock()
			tr.riderCap[d.ID] = d.Capacity
			tr.mu.Unlock()
		}
		cOff += remC
		rOff += remR
		dOff += remD
	}
	return pool, nil
}

func runCustomerVU(ctx context.Context, client *http.Client, cfg Config, pool *ActorPool, actor Actor, idx int, rng *rand.Rand, tr *Tracker) {
	sleepJitter(ctx, rng, cfg.ThinkTime)
	for seq := 0; ctx.Err() == nil; seq++ {
		rest := pool.Restaurants[(idx+seq)%len(pool.Restaurants)]
		total := 200 + rng.Intn(5)*50
		delLat := cfg.CenterLat + (rng.Float64()-0.5)*0.02
		delLng := cfg.CenterLng + (rng.Float64()-0.5)*0.02
		idemKey := fmt.Sprintf("stress-%s-c%d-%d", cfg.RunID, actor.ID, seq)

		t0 := time.Now()
		status, raw, err := doJSON(ctx, client, http.MethodPost, cfg.BaseURL+"/api/orders", actor.Token,
			map[string]string{"Idempotency-Key": idemKey},
			map[string]any{
				"customer":      actor.Email,
				"restaurant_id": rest.ID,
				"delivery_lat":  delLat,
				"delivery_lng":  delLng,
				"total":         total,
			})
		tr.recordHTTP("POST /api/orders", status, time.Since(t0), raw)
		if err != nil || status != http.StatusCreated {
			sleepJitter(ctx, rng, cfg.ThinkTime)
			continue
		}
		var created struct {
			ID     string `json:"id"`
			Status string `json:"status"`
			Total  int    `json:"total"`
		}
		if json.Unmarshal(raw, &created) != nil || created.ID == "" {
			continue
		}

		tr.mu.Lock()
		if prevID, exists := tr.orderByIdem[idemKey]; exists && prevID != created.ID {
			tr.dupIdemOrder.Add(1)
		}
		tr.orderByIdem[idemKey] = created.ID
		tr.orders[created.ID] = &OrderRecord{
			ID:           created.ID,
			CustomerID:   actor.ID,
			RestaurantID: rest.ID,
			Total:        created.Total,
			Status:       created.Status,
			CreatedAt:    time.Now(),
		}
		tr.mu.Unlock()

		// Pay via signed webhook.
		evtID := fmt.Sprintf("stress_%s_evt_%s", cfg.RunID, created.ID)
		payBody, _ := json.Marshal(map[string]any{
			"id":   evtID,
			"type": "payment.succeeded",
			"data": map[string]any{"order_id": created.ID, "amount": created.Total},
		})
		tPay := time.Now()
		payStatus, payRaw, _ := sendWebhook(ctx, client, cfg.BaseURL, cfg.WebhookSecret, payBody)
		tr.recordHTTP("POST /api/payments/webhook", payStatus, time.Since(tPay), payRaw)
		if payStatus == http.StatusOK {
			var pr struct {
				Replayed bool `json:"replayed"`
			}
			_ = json.Unmarshal(payRaw, &pr)
			tr.mu.Lock()
			if !pr.Replayed {
				tr.paymentApplied[evtID]++
				if tr.paymentApplied[evtID] > 1 {
					tr.dupPayment.Add(1)
				}
			}
			if rec, ok := tr.orders[created.ID]; ok {
				rec.Paid = true
			}
			tr.mu.Unlock()
		}

		// Restaurant transitions PLACED -> ACCEPTED -> READY
		tAcc := time.Now()
		accStatus, accRaw, _ := doJSON(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/orders/%s/status", cfg.BaseURL, created.ID),
			rest.Token, nil, map[string]string{"status": "ACCEPTED"})
		tr.recordHTTP("POST /api/orders/:id/status(ACCEPTED)", accStatus, time.Since(tAcc), accRaw)

		if accStatus == http.StatusOK {
			// Optionally cancel 5% of orders in ACCEPTED to exercise cancel invariants.
			if rng.Intn(20) == 0 {
				tCan := time.Now()
				canStatus, canRaw, _ := doJSON(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/orders/%s/status", cfg.BaseURL, created.ID),
					rest.Token, nil, map[string]string{"status": "CANCELLED"})
				tr.recordHTTP("POST /api/orders/:id/status(CANCELLED)", canStatus, time.Since(tCan), canRaw)
				if canStatus == http.StatusOK {
					tr.mu.Lock()
					if rec, ok := tr.orders[created.ID]; ok {
						rec.Status = "CANCELLED"
						rec.Cancelled = true
					}
					tr.mu.Unlock()
				}
			} else {
				nowReady := time.Now()
				tReady := time.Now()
				rdyStatus, rdyRaw, _ := doJSON(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/orders/%s/status", cfg.BaseURL, created.ID),
					rest.Token, nil, map[string]string{"status": "READY"})
				tr.recordHTTP("POST /api/orders/:id/status(READY)", rdyStatus, time.Since(tReady), rdyRaw)
				if rdyStatus == http.StatusOK {
					tr.mu.Lock()
					if rec, ok := tr.orders[created.ID]; ok {
						rec.Status = "READY"
						rec.ReadyAt = &nowReady
					}
					tr.mu.Unlock()
				}
			}
		}

		// Occasional GET /api/orders/:id check
		if rng.Intn(3) == 0 {
			tGet := time.Now()
			gs, graw, _ := doJSON(ctx, client, http.MethodGet, fmt.Sprintf("%s/api/orders/%s", cfg.BaseURL, created.ID), actor.Token, nil, nil)
			tr.recordHTTP("GET /api/orders/:id", gs, time.Since(tGet), graw)
		}

		sleepJitter(ctx, rng, cfg.ThinkTime*3)
	}
}

func runRestaurantVU(ctx context.Context, client *http.Client, cfg Config, actor Actor, idx int, rng *rand.Rand, tr *Tracker) {
	// Ensure restaurant location is set, then periodically check /healthz or /readyz.
	lat := cfg.CenterLat + float64(idx%5)*0.002 - 0.004
	lng := cfg.CenterLng + float64((idx/5)%5)*0.002 - 0.004
	tLoc := time.Now()
	st, raw, _ := doJSON(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/restaurants/%d/location", cfg.BaseURL, actor.ID),
		actor.Token, nil, map[string]float64{"lat": lat, "lng": lng})
	tr.recordHTTP("POST /api/restaurants/:id/location", st, time.Since(tLoc), raw)

	for ctx.Err() == nil {
		sleepJitter(ctx, rng, cfg.ThinkTime*5)
		tH := time.Now()
		hs, hraw, _ := doJSON(ctx, client, http.MethodGet, cfg.BaseURL+"/readyz", "", nil, nil)
		tr.recordHTTP("GET /readyz", hs, time.Since(tH), hraw)
	}
}

func runRiderVU(ctx context.Context, client *http.Client, cfg Config, actor Actor, idx int, rng *rand.Rand, tr *Tracker) {
	angle := float64(idx) * 2.39996
	radiusDeg := 0.004 + float64(idx%10)*0.001
	baseLat := cfg.CenterLat + radiusDeg*math.Cos(angle)
	baseLng := cfg.CenterLng + radiusDeg*math.Sin(angle)

	step := 0
	sendPing := func() {
		lat := baseLat + 0.0004*math.Sin(float64(step)*0.4+angle)
		lng := baseLng + 0.0004*math.Cos(float64(step)*0.4+angle)
		t0 := time.Now()
		tr.mu.Lock()
		tr.lastPingSent[actor.ID] = t0
		tr.mu.Unlock()
		st, raw, _ := doJSON(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/riders/%d/location", cfg.BaseURL, actor.ID),
			actor.Token, nil, map[string]float64{"lat": lat, "lng": lng})
		tr.recordHTTP("POST /api/riders/:id/location", st, time.Since(t0), raw)
		step++
	}

	sendPing()
	sleepJitter(ctx, rng, cfg.ThinkTime)

	pingTicker := time.NewTicker(5 * time.Second)
	defer pingTicker.Stop()
	pollTicker := time.NewTicker(700 * time.Millisecond)
	defer pollTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-pingTicker.C:
			sendPing()
		case <-pollTicker.C:
			tPoll := time.Now()
			st, raw, err := doJSON(ctx, client, http.MethodGet, fmt.Sprintf("%s/api/riders/%d/offers", cfg.BaseURL, actor.ID),
				actor.Token, nil, nil)
			tr.recordHTTP("GET /api/riders/:id/offers", st, time.Since(tPoll), raw)
			if err != nil || st != http.StatusOK {
				continue
			}
			var offers struct {
				Offers []struct {
					OfferID string `json:"offer_id"`
					OrderID string `json:"order_id"`
				} `json:"offers"`
			}
			if json.Unmarshal(raw, &offers) != nil {
				continue
			}
			for _, off := range offers.Offers {
				tAcc := time.Now()
				ast, araw, _ := doJSON(ctx, client, http.MethodPost,
					fmt.Sprintf("%s/api/riders/%d/offers/%s/accept", cfg.BaseURL, actor.ID, off.OfferID),
					actor.Token, nil, nil)
				tr.recordHTTP("POST /api/riders/:id/offers/:offerId/accept", ast, time.Since(tAcc), araw)
				if ast != http.StatusOK {
					continue
				}
				tr.mu.Lock()
				if rec, ok := tr.orders[off.OrderID]; ok {
					if rec.RiderID != nil && *rec.RiderID != actor.ID {
						tr.doubleAssign.Add(1)
						tr.setFirstFailure(fmt.Sprintf("double assignment on order %s", off.OrderID))
					} else {
						rid := actor.ID
						rec.RiderID = &rid
					}
					if rec.ReadyAt != nil {
						tr.dispatchLats = append(tr.dispatchLats, time.Since(*rec.ReadyAt))
					}
				}
				tr.riderActive[actor.ID]++
				if capVal := tr.riderCap[actor.ID]; capVal > 0 && tr.riderActive[actor.ID] > capVal {
					tr.capacityViol.Add(1)
					tr.setFirstFailure(fmt.Sprintf("rider %d exceeded capacity %d", actor.ID, capVal))
				}
				tr.mu.Unlock()

				go finishOrderDelivery(ctx, client, cfg, actor, off.OrderID, rng, tr)
			}
		}
	}
}

func finishOrderDelivery(ctx context.Context, client *http.Client, cfg Config, actor Actor, orderID string, rng *rand.Rand, tr *Tracker) {
	sleepJitter(ctx, rng, 200*time.Millisecond)
	tPick := time.Now()
	pst, praw, _ := doJSON(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/orders/%s/status", cfg.BaseURL, orderID),
		actor.Token, nil, map[string]string{"status": "PICKED_UP"})
	tr.recordHTTP("POST /api/orders/:id/status(PICKED_UP)", pst, time.Since(tPick), praw)

	sleepJitter(ctx, rng, 250*time.Millisecond)
	tDel := time.Now()
	dst, draw, _ := doJSON(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/orders/%s/status", cfg.BaseURL, orderID),
		actor.Token, nil, map[string]string{"status": "DELIVERED"})
	tr.recordHTTP("POST /api/orders/:id/status(DELIVERED)", dst, time.Since(tDel), draw)
	if dst == http.StatusOK {
		now := time.Now()
		tr.mu.Lock()
		if tr.riderActive[actor.ID] > 0 {
			tr.riderActive[actor.ID]--
		}
		if rec, ok := tr.orders[orderID]; ok {
			rec.Status = "DELIVERED"
			rec.DeliveredAt = &now
		}
		tr.mu.Unlock()
	}
}

func runSSEObserver(ctx context.Context, client *http.Client, cfg Config, pool *ActorPool, tr *Tracker) {
	ticker := time.NewTicker(4 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		var targetOrderID string
		var targetCustToken string
		tr.mu.Lock()
		for id, rec := range tr.orders {
			if rec.Status == "READY" && rec.RiderID != nil && !rec.Cancelled {
				targetOrderID = id
				for _, c := range pool.Customers {
					if c.ID == rec.CustomerID {
						targetCustToken = c.Token
						break
					}
				}
				break
			}
		}
		tr.mu.Unlock()

		if targetOrderID == "" || targetCustToken == "" {
			continue
		}

		streamCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, fmt.Sprintf("%s/api/orders/%s/track", cfg.BaseURL, targetOrderID), nil)
		if err != nil {
			cancel()
			continue
		}
		req.Header.Set("Authorization", "Bearer "+targetCustToken)
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			continue
		}
		tr.incAction("SSE /api/orders/:id/track")
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data: ") {
				var ev struct {
					RiderID *int64 `json:"rider_id"`
				}
				if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev) == nil && ev.RiderID != nil {
					tr.mu.Lock()
					if sentAt, ok := tr.lastPingSent[*ev.RiderID]; ok {
						d := time.Since(sentAt)
						if d >= 0 && d < 30*time.Second {
							tr.sseDelays = append(tr.sseDelays, d)
						}
					}
					tr.mu.Unlock()
				}
			}
		}
		_ = resp.Body.Close()
		cancel()
	}
}

func sendWebhook(ctx context.Context, client *http.Client, baseURL, secret string, rawBody []byte) (int, []byte, error) {
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	sig := fmt.Sprintf("t=%s,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/payments/webhook", bytes.NewReader(rawBody))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", sig)
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, raw, nil
}

func doJSON(ctx context.Context, client *http.Client, method, url, token string, headers map[string]string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, raw, err
}

func (tr *Tracker) printLiveSummary(elapsed time.Duration) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	created := tr.actions["POST /api/orders"]
	delivered := tr.actions["POST /api/orders/:id/status(DELIVERED)"]
	pings := tr.actions["POST /api/riders/:id/location"]
	log.Printf("[live %s] orders=%d delivered=%d pings=%d 5xx=%d double_assign=%d cap_viol=%d",
		elapsed.Round(time.Second), created, delivered, pings, tr.server5xx.Load(), tr.doubleAssign.Load(), tr.capacityViol.Load())
}

func (tr *Tracker) buildReport(cfg Config, elapsed time.Duration) Report {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	actionsCopy := make(map[string]int64, len(tr.actions))
	for k, v := range tr.actions {
		actionsCopy[k] = v
	}
	statusCopy := make(map[int]int64, len(tr.statusCodes))
	for k, v := range tr.statusCodes {
		statusCopy[k] = v
	}
	epLatency := make(map[string]EndpointStat, len(tr.latencies))
	for k, durs := range tr.latencies {
		epLatency[k] = summarizeDurations(durs)
	}
	dispStat := summarizeDurations(tr.dispatchLats)
	sseStat := summarizeDurations(tr.sseDelays)

	invs := []InvariantResult{
		{Name: "no_double_rider_assignment", Status: passFail(tr.doubleAssign.Load() == 0), Evidence: fmt.Sprintf("violations=%d", tr.doubleAssign.Load())},
		{Name: "no_rider_capacity_violation", Status: passFail(tr.capacityViol.Load() == 0), Evidence: fmt.Sprintf("violations=%d", tr.capacityViol.Load())},
		{Name: "no_duplicate_idempotent_order", Status: passFail(tr.dupIdemOrder.Load() == 0), Evidence: fmt.Sprintf("violations=%d", tr.dupIdemOrder.Load())},
		{Name: "payment_event_applied_once", Status: passFail(tr.dupPayment.Load() == 0), Evidence: fmt.Sprintf("violations=%d", tr.dupPayment.Load())},
		{Name: "standard_error_format", Status: passFail(tr.badErrorFormat.Load() == 0), Evidence: fmt.Sprintf("non_standard_errors=%d", tr.badErrorFormat.Load())},
		{Name: "zero_5xx_errors", Status: passFail(tr.server5xx.Load() == 0), Evidence: fmt.Sprintf("5xx_count=%d", tr.server5xx.Load())},
	}

	exitCode := 0
	for _, inv := range invs {
		if inv.Status != "PASS" {
			exitCode = 1
		}
	}

	return Report{
		RunID:           cfg.RunID,
		Mode:            cfg.Mode,
		BaseURL:         cfg.BaseURL,
		Seed:            cfg.Seed,
		Users:           cfg.Users,
		Duration:        cfg.Duration.String(),
		Elapsed:         elapsed.Round(time.Millisecond).String(),
		ActionCounts:    actionsCopy,
		StatusCounts:    statusCopy,
		EndpointLatency: epLatency,
		DispatchLatency: dispStat,
		SSEDelay:        sseStat,
		Invariants:      invs,
		FirstFailure:    tr.firstFailure,
		ExitCode:        exitCode,
	}
}

func summarizeDurations(durs []time.Duration) EndpointStat {
	if len(durs) == 0 {
		return EndpointStat{}
	}
	cp := append([]time.Duration(nil), durs...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	toMs := func(d time.Duration) float64 {
		return math.Round(float64(d.Microseconds())/10.0) / 100.0
	}
	p := func(pct float64) float64 {
		idx := int(float64(len(cp)-1) * pct)
		return toMs(cp[idx])
	}
	return EndpointStat{
		Count: int64(len(cp)),
		P50Ms: p(0.50),
		P95Ms: p(0.95),
		P99Ms: p(0.99),
		MaxMs: toMs(cp[len(cp)-1]),
	}
}

func printFinalReport(r Report) {
	fmt.Printf("\n=== STRESS REPORT (%s) ===\n", r.RunID)
	fmt.Printf("base_url=%s mode=%s users=%d elapsed=%s seed=%d\n", r.BaseURL, r.Mode, r.Users, r.Elapsed, r.Seed)
	fmt.Printf("status_counts=%v\n", r.StatusCounts)
	fmt.Printf("dispatch_latency_ms: count=%d p50=%.2f p95=%.2f p99=%.2f max=%.2f\n",
		r.DispatchLatency.Count, r.DispatchLatency.P50Ms, r.DispatchLatency.P95Ms, r.DispatchLatency.P99Ms, r.DispatchLatency.MaxMs)
	fmt.Printf("sse_delay_ms: count=%d p50=%.2f p95=%.2f p99=%.2f max=%.2f\n",
		r.SSEDelay.Count, r.SSEDelay.P50Ms, r.SSEDelay.P95Ms, r.SSEDelay.P99Ms, r.SSEDelay.MaxMs)
	for _, inv := range r.Invariants {
		fmt.Printf("invariant %-30s %s (%s)\n", inv.Name, inv.Status, inv.Evidence)
	}
	if r.FirstFailure != "" {
		fmt.Printf("first_failure=%s\n", r.FirstFailure)
	}
}

func passFail(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func sleepJitter(ctx context.Context, rng *rand.Rand, base time.Duration) {
	if base <= 0 {
		return
	}
	d := base/2 + time.Duration(rng.Int63n(int64(base)+1))
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

func envInt(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func envInt64(key string, def int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}

func envDuration(key string, def time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
