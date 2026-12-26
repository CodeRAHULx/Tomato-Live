package auth

import (
	"errors"
	"net/mail"
	"strings"
)

var (
	ErrInvalidEmail    = errors.New("invalid email")
	ErrInvalidPassword = errors.New("password must be 8 to 72 bytes")
	ErrInvalidRole     = errors.New("invalid role")
)

type Role string

const (
	RoleCustomer   Role = "customer"
	RoleRestaurant Role = "restaurant"
	RoleRider      Role = "rider"
	RoleAdmin      Role = "admin"
)

func ValidateEmail(value string) error {
	if value == "" || len(value) > 254 || strings.TrimSpace(value) != value {
		return ErrInvalidEmail
	}
	address, err := mail.ParseAddress(value)
	if err != nil || address.Address != value {
		return ErrInvalidEmail
	}
	return nil
}

func ValidatePassword(value string) error {
	if length := len(value); length < 8 || length > 72 {
		return ErrInvalidPassword
	}
	return nil
}

func ValidateRole(value string) error {
	switch Role(value) {
	case RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin:
		return nil
	default:
		return ErrInvalidRole
	}
}
