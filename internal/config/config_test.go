package config

import "testing"

func TestLoad(t *testing.T) {
	tests := []struct {
		name        string
		address     string
		databaseURL string
		environment string
		wantError   bool
	}{
		{"defaults address", "", "postgres://tomato:secret@localhost:5432/tomato?sslmode=verify-full", "", false},
		{"custom address", "127.0.0.1:9090", "postgres://tomato:secret@localhost:5432/tomato?sslmode=verify-full", "", false},
		{"development allows local database", ":8080", "postgres://tomato:secret@localhost:5432/tomato?sslmode=disable", "development", false},
		{"production requires verified TLS", ":8080", "postgres://tomato:secret@localhost:5432/tomato", "", true},
		{"production rejects ambiguous TLS settings", ":8080", "postgres://tomato:secret@localhost:5432/tomato?sslmode=verify-full&sslmode=disable", "", true},
		{"missing database URL", ":8080", "", "", true},
		{"invalid database scheme", ":8080", "https://localhost/database", "", true},
		{"invalid address", "localhost", "postgres://localhost/database?sslmode=verify-full", "", true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("TOMATO_ADDR", test.address)
			t.Setenv("DATABASE_URL", test.databaseURL)
			t.Setenv("TOMATO_ENV", test.environment)
			config, err := Load()
			if (err != nil) != test.wantError {
				t.Fatalf("Load() error = %v, want error %t", err, test.wantError)
			}
			if err == nil && test.address == "" && config.Address != ":8080" {
				t.Fatalf("default address = %q, want %q", config.Address, ":8080")
			}
		})
	}
}
