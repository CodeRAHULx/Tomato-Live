package auth

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateEmail(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		wantErr error
	}{
		{"standard address", "alex@example.com", nil},
		{"subdomain", "alex@orders.example.com", nil},
		{"missing at sign", "alex.example.com", ErrInvalidEmail},
		{"missing local part", "@example.com", ErrInvalidEmail},
		{"missing domain", "alex@", ErrInvalidEmail},
		{"display name", "Alex <alex@example.com>", ErrInvalidEmail},
		{"surrounding whitespace", " alex@example.com ", ErrInvalidEmail},
		{"empty", "", ErrInvalidEmail},
		{"too long", strings.Repeat("a", 243) + "@example.com", ErrInvalidEmail},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := ValidateEmail(test.value); !errors.Is(err, test.wantErr) {
				t.Fatalf("ValidateEmail() error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestValidatePasswordUsesByteLength(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		wantErr error
	}{
		{"below minimum", "1234567", ErrInvalidPassword},
		{"minimum", "12345678", nil},
		{"unicode minimum measured in bytes", "éééé", nil},
		{"maximum", strings.Repeat("a", 72), nil},
		{"above maximum", strings.Repeat("a", 73), ErrInvalidPassword},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := ValidatePassword(test.value); !errors.Is(err, test.wantErr) {
				t.Fatalf("ValidatePassword() error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestValidateRole(t *testing.T) {
	for _, role := range []string{"customer", "restaurant", "rider", "admin"} {
		t.Run(role, func(t *testing.T) {
			if err := ValidateRole(role); err != nil {
				t.Fatalf("ValidateRole(%q) error = %v", role, err)
			}
		})
	}

	for _, role := range []string{"", "CUSTOMER", "owner"} {
		t.Run("reject_"+role, func(t *testing.T) {
			if err := ValidateRole(role); !errors.Is(err, ErrInvalidRole) {
				t.Fatalf("ValidateRole(%q) error = %v, want %v", role, err, ErrInvalidRole)
			}
		})
	}
}
