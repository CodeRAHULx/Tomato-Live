package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

var (
	ErrEmailExists        = errors.New("email already registered")
	ErrUserNotFound       = errors.New("user not found")
	ErrInvalidCredentials = errors.New("invalid email or password")
	ErrAdminRegistration  = errors.New("admin registration is not allowed")
	ErrAdminConflict      = errors.New("configured admin email belongs to a non-admin user")
	ErrInvalidToken       = errors.New("invalid token")
)

type User struct {
	ID           int64
	Email        string
	PasswordHash string
	Role         Role
}

type UserRepository interface {
	CreateUser(ctx context.Context, email string, passwordHash string, role Role) (User, error)
	CreateRider(ctx context.Context, email string, passwordHash string, capacity int) (User, error)
	GetUserByEmail(ctx context.Context, email string) (User, error)
	SeedAdmin(ctx context.Context, email string, passwordHash string) error
}

type Claims struct {
	Role Role `json:"role"`
	jwt.RegisteredClaims
}

type Service struct {
	repository UserRepository
	jwtSecret  []byte
}

func NewService(repository UserRepository, jwtSecret string) (*Service, error) {
	if repository == nil {
		return nil, errors.New("user repository is required")
	}
	if len(jwtSecret) < 32 {
		return nil, errors.New("JWT secret must be at least 32 bytes")
	}
	return &Service{
		repository: repository,
		jwtSecret:  []byte(jwtSecret),
	}, nil
}

func (service *Service) Register(ctx context.Context, email string, password string, role string) (User, error) {
	if err := ValidateEmail(email); err != nil {
		return User{}, err
	}
	if err := ValidatePassword(password); err != nil {
		return User{}, err
	}
	if err := ValidateRole(role); err != nil {
		return User{}, err
	}
	if Role(role) == RoleAdmin {
		return User{}, ErrAdminRegistration
	}

	passwordHash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return User{}, fmt.Errorf("hash registration password: %w", err)
	}
	user, err := service.repository.CreateUser(ctx, strings.ToLower(email), string(passwordHash), Role(role))
	if err != nil {
		return User{}, err
	}
	return user, nil
}

func (service *Service) RegisterRider(ctx context.Context, email string, password string, capacity int) (User, error) {
	if err := ValidateEmail(email); err != nil {
		return User{}, err
	}
	if err := ValidatePassword(password); err != nil {
		return User{}, err
	}
	if capacity < 1 {
		return User{}, errors.New("rider capacity must be positive")
	}
	passwordHash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return User{}, fmt.Errorf("hash rider registration password: %w", err)
	}
	user, err := service.repository.CreateRider(ctx, strings.ToLower(email), string(passwordHash), capacity)
	if err != nil {
		return User{}, err
	}
	return user, nil
}

// HashPassword validates and hashes a password using the service's standard bcrypt cost.
func (service *Service) HashPassword(password string) (string, error) {
	if err := ValidatePassword(password); err != nil {
		return "", err
	}
	passwordHash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return "", fmt.Errorf("hash password: %w", err)
	}
	return string(passwordHash), nil
}

// RegisterWithHash creates a non-admin user from a precomputed password hash and returns a signed JWT.
func (service *Service) RegisterWithHash(ctx context.Context, email, passwordHash, role string) (User, string, error) {
	if err := ValidateEmail(email); err != nil {
		return User{}, "", err
	}
	if err := ValidateRole(role); err != nil {
		return User{}, "", err
	}
	if Role(role) == RoleAdmin {
		return User{}, "", ErrAdminRegistration
	}
	if strings.TrimSpace(passwordHash) == "" {
		return User{}, "", errors.New("password hash is required")
	}
	user, err := service.repository.CreateUser(ctx, strings.ToLower(email), passwordHash, Role(role))
	if err != nil {
		return User{}, "", err
	}
	token, err := service.issueToken(user)
	if err != nil {
		return User{}, "", err
	}
	return user, token, nil
}

// RegisterRiderWithHash creates a rider from a precomputed password hash and returns a signed JWT.
func (service *Service) RegisterRiderWithHash(ctx context.Context, email, passwordHash string, capacity int) (User, string, error) {
	if err := ValidateEmail(email); err != nil {
		return User{}, "", err
	}
	if capacity < 1 {
		return User{}, "", errors.New("rider capacity must be positive")
	}
	if strings.TrimSpace(passwordHash) == "" {
		return User{}, "", errors.New("password hash is required")
	}
	user, err := service.repository.CreateRider(ctx, strings.ToLower(email), passwordHash, capacity)
	if err != nil {
		return User{}, "", err
	}
	token, err := service.issueToken(user)
	if err != nil {
		return User{}, "", err
	}
	return user, token, nil
}

func (service *Service) Login(ctx context.Context, email string, password string) (string, error) {
	if ValidateEmail(email) != nil || ValidatePassword(password) != nil {
		return "", ErrInvalidCredentials
	}
	user, err := service.repository.GetUserByEmail(ctx, strings.ToLower(email))
	if errors.Is(err, ErrUserNotFound) || errors.Is(err, ErrInvalidCredentials) {
		return "", ErrInvalidCredentials
	}
	if err != nil {
		return "", fmt.Errorf("look up login user: %w", err)
	}
	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)); err != nil {
		return "", ErrInvalidCredentials
	}

	return service.issueToken(user)
}

func (service *Service) issueToken(user User) (string, error) {
	now := time.Now().UTC()
	claims := Claims{
		Role: user.Role,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   fmt.Sprintf("%d", user.ID),
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(24 * time.Hour)),
		},
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signedToken, err := token.SignedString(service.jwtSecret)
	if err != nil {
		return "", fmt.Errorf("sign login token: %w", err)
	}
	return signedToken, nil
}

func (service *Service) ParseToken(tokenString string) (Claims, error) {
	claims := new(Claims)
	token, err := jwt.ParseWithClaims(
		tokenString,
		claims,
		func(token *jwt.Token) (any, error) {
			if token.Method.Alg() != jwt.SigningMethodHS256.Alg() {
				return nil, ErrInvalidToken
			}
			return service.jwtSecret, nil
		},
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithExpirationRequired(),
	)
	if err != nil || token == nil || !token.Valid || claims.Subject == "" || ValidateRole(string(claims.Role)) != nil {
		return Claims{}, ErrInvalidToken
	}
	return *claims, nil
}

func (service *Service) SeedAdmin(ctx context.Context, email string, password string) error {
	if err := ValidateEmail(email); err != nil {
		return err
	}
	if err := ValidatePassword(password); err != nil {
		return err
	}
	passwordHash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return fmt.Errorf("hash admin password: %w", err)
	}
	return service.repository.SeedAdmin(ctx, strings.ToLower(email), string(passwordHash))
}
