package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/CodeRAHULx/Tomato-Live/internal/auth"
	"github.com/CodeRAHULx/Tomato-Live/internal/config"
	"github.com/CodeRAHULx/Tomato-Live/internal/httpapi"
	"github.com/CodeRAHULx/Tomato-Live/internal/storage/postgres"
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

	db, err := postgres.Open(startupContext, cfg.DatabaseURL)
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
	server := &http.Server{
		Addr:              cfg.Address,
		Handler:           httpapi.NewHandlerWithEval(repository, authService, cfg.EnableEval, db.PingContext),
		MaxHeaderBytes:    1 << 20,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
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
