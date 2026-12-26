package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Address       string
	DatabaseURL   string
	Environment   string
	JWTSecret     string
	EnableEval    bool
	AdminEmail    string
	AdminPassword string
}

func Load() (Config, error) {
	address := strings.TrimSpace(os.Getenv("TOMATO_ADDR"))
	if address == "" {
		address = ":8080"
	}
	if err := validateAddress(address); err != nil {
		return Config{}, err
	}

	databaseURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if databaseURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	parsedURL, err := url.Parse(databaseURL)
	if err != nil || (parsedURL.Scheme != "postgres" && parsedURL.Scheme != "postgresql") || parsedURL.Hostname() == "" || parsedURL.User == nil || parsedURL.User.Username() == "" || parsedURL.Path == "" || parsedURL.Path == "/" {
		return Config{}, errors.New("DATABASE_URL must be a valid PostgreSQL URL")
	}

	environment := strings.TrimSpace(os.Getenv("TOMATO_ENV"))
	if environment == "" {
		environment = "production"
	}
	if environment != "production" && environment != "development" && environment != "test" {
		return Config{}, errors.New("TOMATO_ENV must be production, development, or test")
	}
	if environment == "production" {
		sslModes := parsedURL.Query()["sslmode"]
		if len(sslModes) != 1 || sslModes[0] != "verify-full" {
			return Config{}, errors.New("production DATABASE_URL must set sslmode=verify-full")
		}
	}

	jwtSecret := os.Getenv("JWT_SECRET")
	if strings.TrimSpace(jwtSecret) == "" {
		return Config{}, errors.New("JWT_SECRET is required")
	}
	if len(jwtSecret) < 32 {
		return Config{}, errors.New("JWT_SECRET must be at least 32 bytes")
	}

	enableEval := false
	if value := strings.TrimSpace(os.Getenv("ENABLE_EVAL")); value != "" {
		enableEval, err = strconv.ParseBool(value)
		if err != nil {
			return Config{}, errors.New("ENABLE_EVAL must be true or false")
		}
	}

	adminEmail := strings.TrimSpace(os.Getenv("ADMIN_EMAIL"))
	adminPassword := os.Getenv("ADMIN_PASSWORD")
	if (adminEmail == "") != (adminPassword == "") {
		return Config{}, errors.New("ADMIN_EMAIL and ADMIN_PASSWORD must be set together")
	}

	return Config{
		Address:       address,
		DatabaseURL:   databaseURL,
		Environment:   environment,
		JWTSecret:     jwtSecret,
		EnableEval:    enableEval,
		AdminEmail:    adminEmail,
		AdminPassword: adminPassword,
	}, nil
}

func validateAddress(address string) error {
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("TOMATO_ADDR must be a host:port address: %w", err)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 0 || portNumber > 65535 {
		return errors.New("TOMATO_ADDR port must be between 0 and 65535")
	}
	return nil
}
