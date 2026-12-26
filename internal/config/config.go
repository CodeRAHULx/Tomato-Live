package config

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultDispatchRadiusKm     = 5.0
	DefaultDispatchOfferTTL     = 30 * time.Second
	DefaultGeminiModel          = "gemini-3.5-flash-lite"
	DefaultAuthRateLimitPerMin  = 10
	DefaultSupportRateLimitPerM = 5
)

type Config struct {
	Address               string
	DatabaseURL           string
	Environment           string
	JWTSecret             string
	EnableEval            bool
	AdminEmail            string
	AdminPassword         string
	RedisURL              string
	DispatchRadiusKm      float64
	DispatchOfferTTL      time.Duration
	PaymentWebhookSecret  string
	GeminiAPIKey          string
	GeminiModel           string
	AuthRateLimitPerMin   int
	SupportRateLimitPerMn int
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

	redisURL := strings.TrimSpace(os.Getenv("REDIS_URL"))
	if redisURL == "" {
		return Config{}, errors.New("REDIS_URL is required")
	}
	redisParsedURL, err := url.Parse(redisURL)
	if err != nil || (redisParsedURL.Scheme != "redis" && redisParsedURL.Scheme != "rediss") || redisParsedURL.Hostname() == "" {
		return Config{}, errors.New("REDIS_URL must be a valid redis:// or rediss:// URL")
	}

	dispatchRadiusKm := DefaultDispatchRadiusKm
	if value := strings.TrimSpace(os.Getenv("DISPATCH_RADIUS_KM")); value != "" {
		parsedRadius, parseErr := strconv.ParseFloat(value, 64)
		if parseErr != nil || math.IsNaN(parsedRadius) || math.IsInf(parsedRadius, 0) || parsedRadius <= 0 {
			return Config{}, errors.New("DISPATCH_RADIUS_KM must be a positive number")
		}
		dispatchRadiusKm = parsedRadius
	}

	dispatchOfferTTL := DefaultDispatchOfferTTL
	if value := strings.TrimSpace(os.Getenv("DISPATCH_OFFER_TTL")); value != "" {
		parsedTTL, parseErr := time.ParseDuration(value)
		if parseErr != nil || parsedTTL <= 0 {
			return Config{}, errors.New("DISPATCH_OFFER_TTL must be a positive duration")
		}
		dispatchOfferTTL = parsedTTL
	}

	paymentWebhookSecret := os.Getenv("PAYMENT_WEBHOOK_SECRET")
	geminiAPIKey := strings.TrimSpace(os.Getenv("GEMINI_API_KEY"))
	geminiModel := strings.TrimSpace(os.Getenv("GEMINI_MODEL"))
	if geminiModel == "" {
		geminiModel = DefaultGeminiModel
	}

	authRateLimit := DefaultAuthRateLimitPerMin
	if value := strings.TrimSpace(os.Getenv("RATE_LIMIT_AUTH_PER_MINUTE")); value != "" {
		parsed, parseErr := strconv.Atoi(value)
		if parseErr != nil || parsed < 1 {
			return Config{}, errors.New("RATE_LIMIT_AUTH_PER_MINUTE must be a positive integer")
		}
		authRateLimit = parsed
	}

	supportRateLimit := DefaultSupportRateLimitPerM
	if value := strings.TrimSpace(os.Getenv("RATE_LIMIT_SUPPORT_PER_MINUTE")); value != "" {
		parsed, parseErr := strconv.Atoi(value)
		if parseErr != nil || parsed < 1 {
			return Config{}, errors.New("RATE_LIMIT_SUPPORT_PER_MINUTE must be a positive integer")
		}
		supportRateLimit = parsed
	}

	return Config{
		Address:               address,
		DatabaseURL:           databaseURL,
		Environment:           environment,
		JWTSecret:             jwtSecret,
		EnableEval:            enableEval,
		AdminEmail:            adminEmail,
		AdminPassword:         adminPassword,
		RedisURL:              redisURL,
		DispatchRadiusKm:      dispatchRadiusKm,
		DispatchOfferTTL:      dispatchOfferTTL,
		PaymentWebhookSecret:  paymentWebhookSecret,
		GeminiAPIKey:          geminiAPIKey,
		GeminiModel:           geminiModel,
		AuthRateLimitPerMin:   authRateLimit,
		SupportRateLimitPerMn: supportRateLimit,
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
