package main

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/config"
	"github.com/CodeRAHULx/Tomato-Live/internal/dispatch"
	"github.com/CodeRAHULx/Tomato-Live/internal/httpapi"
	"github.com/CodeRAHULx/Tomato-Live/internal/orders"
	"github.com/CodeRAHULx/Tomato-Live/internal/riders"
	"github.com/CodeRAHULx/Tomato-Live/internal/storage/postgres"
	"github.com/CodeRAHULx/Tomato-Live/internal/support"
	"github.com/CodeRAHULx/Tomato-Live/internal/tracking"
)

func main() {
	if err := run(); err != nil {
		slog.Error("API stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startupContext, cancelStartup := context.WithTimeout(signals, 15*time.Second)
	defer cancelStartup()

	db, err := openPostgresWithRetry(startupContext, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer func() {
		if err := db.Close(); err != nil {
			slog.Error("close database connection pool", "error", err)
		}
	}()
	if err := postgres.Migrate(startupContext, db); err != nil {
		return err
	}

	repository := postgres.NewRepository(db)
	authService, err := auth.NewService(repository, cfg.JWTSecret)
	if err != nil {
		return err
	}
	if cfg.AdminEmail != "" {
		if err := authService.SeedAdmin(startupContext, cfg.AdminEmail, cfg.AdminPassword); err != nil {
			return err
		}
	}
	locationStore, err := riders.Open(cfg.RedisURL)
	if err != nil {
		return err
	}
	defer func() {
		if err := locationStore.Close(); err != nil {
			slog.Error("close Redis connection pool", "error", err)
		}
	}()
	cleanupContext, stopCleanup := context.WithCancel(signals)
	defer stopCleanup()
	go locationStore.StartCleanup(cleanupContext, 10*time.Second)

	trackingHub := tracking.NewHub()

	var dispatcher *dispatch.Service
	dispatcher, err = dispatch.NewService(repository, locationStore, dispatch.Config{
		RadiusKm: cfg.DispatchRadiusKm,
		OfferTTL: cfg.DispatchOfferTTL,
		OnOrderAssigned: func(ctx context.Context, order orders.Order) {
			event := httpapi.BuildTrackingEvent(ctx, "status", order, locationStore, dispatcher, nil)
			trackingHub.Publish(order.ID, event)
		},
	})
	if err != nil {
		return err
	}
	go dispatcher.Start(cleanupContext, time.Second)

	var aiClient support.AIClient
	if cfg.GeminiAPIKey != "" {
		aiClient = support.NewGeminiClient(cfg.GeminiAPIKey, cfg.GeminiModel)
	}
	supportService := support.NewService(locationStore, dispatcher, aiClient)

	server := &http.Server{
		Addr: cfg.Address,
		Handler: httpapi.NewHandlerWithOptions(httpapi.HandlerOptions{
			Repository:  repository,
			AuthService: authService,
			EnableEval:  cfg.EnableEval,
			ReadinessCheck: func(ctx context.Context) error {
				if err := db.PingContext(ctx); err != nil {
					return err
				}
				return locationStore.Health(ctx)
			},
			LocationStore:        locationStore,
			Dispatcher:           dispatcher,
			PaymentProcessor:     repository,
			PaymentWebhookSecret: cfg.PaymentWebhookSecret,
			TrackingHub:          trackingHub,
			SupportService:       supportService,
			AuthRateLimiter:      httpapi.NewRateLimiter(cfg.AuthRateLimitPerMin, time.Minute, nil),
			SupportRateLimiter:   httpapi.NewRateLimiter(cfg.SupportRateLimitPerMn, time.Minute, nil),
		}),
		MaxHeaderBytes:    1 << 20,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		slog.Info("Tomato API listening", "address", cfg.Address)
		serverErrors <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-signals.Done():
		shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdownContext); err != nil {
			if closeErr := server.Close(); closeErr != nil {
				return errors.Join(err, closeErr)
			}
			return err
		}
	}
	return nil
}

func openPostgresWithRetry(ctx context.Context, databaseURL string) (*sql.DB, error) {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		db, err := postgres.Open(ctx, databaseURL)
		if err == nil {
			return db, nil
		}
		lastErr = err
		select {
		case <-ctx.Done():
			return nil, lastErr
		case <-time.After(500 * time.Millisecond):
		}
	}
	return nil, lastErr
}
