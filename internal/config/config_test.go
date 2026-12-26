package config

import (
	"crypto/rand"
	"encoding/hex"
	"testing"
)

func TestLoad(t *testing.T) {
	randomBytes := make([]byte, 32)
	if _, err := rand.Read(randomBytes); err != nil {
		t.Fatalf("generate test key: %v", err)
	}
	jwtSecret := hex.EncodeToString(randomBytes)
	adminPassword := "test-" + jwtSecret

	tests := []struct {
		name        string
		address     string
		databaseURL string
		environment string
		jwtSecret   string
		enableEval  string
		adminEmail  string
		adminPass   string
		wantError   bool
	}{
		{"defaults address", "", "postgres://tomato@localhost:5432/tomato?sslmode=verify-full", "", jwtSecret, "", "", "", false},
		{"custom address", "127.0.0.1:9090", "postgres://tomato@localhost:5432/tomato?sslmode=verify-full", "", jwtSecret, "", "", "", false},
		{"development allows local database", ":8080", "postgres://tomato@localhost:5432/tomato?sslmode=disable", "development", jwtSecret, "", "", "", false},
		{"eval can be enabled", ":8080", "postgres://tomato@localhost:5432/tomato?sslmode=verify-full", "", jwtSecret, "true", "", "", false},
		{"admin values are loaded together", ":8080", "postgres://tomato@localhost:5432/tomato?sslmode=verify-full", "", jwtSecret, "", "admin@example.com", adminPassword, false},
		{"production requires verified TLS", ":8080", "postgres://tomato@localhost:5432/tomato", "", jwtSecret, "", "", "", true},
		{"production rejects ambiguous TLS settings", ":8080", "postgres://tomato@localhost:5432/tomato?sslmode=verify-full&sslmode=disable", "", jwtSecret, "", "", "", true},
		{"missing database URL", ":8080", "", "", jwtSecret, "", "", "", true},
		{"invalid database scheme", ":8080", "https://localhost/database", "", jwtSecret, "", "", "", true},
		{"invalid address", "localhost", "postgres://localhost/database?sslmode=verify-full", "", jwtSecret, "", "", "", true},
		{"missing JWT secret", ":8080", "postgres://tomato@localhost:5432/tomato?sslmode=verify-full", "", "", "", "", "", true},
		{"short JWT secret", ":8080", "postgres://tomato@localhost:5432/tomato?sslmode=verify-full", "", "short", "", "", "", true},
		{"invalid eval setting", ":8080", "postgres://tomato@localhost:5432/tomato?sslmode=verify-full", "", jwtSecret, "sometimes", "", "", true},
		{"incomplete admin settings", ":8080", "postgres://tomato@localhost:5432/tomato?sslmode=verify-full", "", jwtSecret, "", "admin@example.com", "", true},
		{"missing JWT secret", ":8080", "postgres://tomato:secret@localhost:5432/tomato?sslmode=verify-full", "", "", "", "", "", true},
		{"short JWT secret", ":8080", "postgres://tomato:secret@localhost:5432/tomato?sslmode=verify-full", "", "short", "", "", "", true},
		{"invalid eval setting", ":8080", "postgres://tomato:secret@localhost:5432/tomato?sslmode=verify-full", "", "0123456789abcdef0123456789abcdef", "sometimes", "", "", true},
		{"incomplete admin settings", ":8080", "postgres://tomato:secret@localhost:5432/tomato?sslmode=verify-full", "", "0123456789abcdef0123456789abcdef", "", "admin@example.com", "", true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("TOMATO_ADDR", test.address)
			t.Setenv("DATABASE_URL", test.databaseURL)
			t.Setenv("TOMATO_ENV", test.environment)
			t.Setenv("JWT_SECRET", test.jwtSecret)
			t.Setenv("ENABLE_EVAL", test.enableEval)
			t.Setenv("ADMIN_EMAIL", test.adminEmail)
			t.Setenv("ADMIN_PASSWORD", test.adminPass)
			config, err := Load()
			if (err != nil) != test.wantError {
				t.Fatalf("Load() error = %v, want error %t", err, test.wantError)
			}
			if err == nil && test.address == "" && config.Address != ":8080" {
				t.Fatalf("default address = %q, want %q", config.Address, ":8080")
			}
			if err == nil && config.EnableEval != (test.enableEval == "true") {
				t.Fatalf("EnableEval = %t, want %t", config.EnableEval, test.enableEval == "true")
			}
			if err == nil && (config.AdminEmail != test.adminEmail || config.AdminPassword != test.adminPass) {
				t.Fatalf("admin settings were not loaded as configured")
			}
		})
	}
}
