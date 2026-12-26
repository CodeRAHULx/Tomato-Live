package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

func TestRegisterLoginAndJWT(t *testing.T) {
	service, repository, password := newTestService(t)

	user, err := service.Register(context.Background(), "Alex@example.com", password, string(RoleCustomer))
	if err != nil {
		t.Fatalf("register user: %v", err)
	}
	if user.Email != "alex@example.com" || user.Role != RoleCustomer {
		t.Fatalf("registered user = %+v, want normalized email and customer role", user)
	}
	if user.PasswordHash == password {
		t.Fatal("stored password is not hashed")
	}
	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)); err != nil {
		t.Fatal("stored password hash does not match the submitted password")
	}

	token, err := service.Login(context.Background(), "alex@example.com", password)
	if err != nil {
		t.Fatalf("login user: %v", err)
	}
	claims, err := service.ParseToken(token)
	if err != nil {
		t.Fatalf("parse issued token: %v", err)
	}
	if claims.Subject != strconv.FormatInt(user.ID, 10) || claims.Role != RoleCustomer {
		t.Fatalf("claims = %+v, want user subject and customer role", claims)
	}
	if claims.ExpiresAt == nil || claims.IssuedAt == nil || claims.ExpiresAt.Sub(claims.IssuedAt.Time) != 24*time.Hour {
		t.Fatalf("token lifetime = (%v, %v), want 24 hours", claims.IssuedAt, claims.ExpiresAt)
	}
	if repository.userCount() != 1 {
		t.Fatalf("user count = %d, want 1", repository.userCount())
	}
}

func TestRegisterRejectsAdminAndInvalidValues(t *testing.T) {
	service, repository, password := newTestService(t)
	email := randomTestString(t, 12) + "@example.test"

	if _, err := service.Register(context.Background(), email, password, string(RoleAdmin)); !errors.Is(err, ErrAdminRegistration) {
		t.Fatalf("admin registration error = %v, want %v", err, ErrAdminRegistration)
	}
	if _, err := service.Register(context.Background(), email, password, "unknown"); !errors.Is(err, ErrInvalidRole) {
		t.Fatalf("unknown role error = %v, want %v", err, ErrInvalidRole)
	}
	if _, err := service.Register(context.Background(), "not-an-email", password, string(RoleCustomer)); !errors.Is(err, ErrInvalidEmail) {
		t.Fatalf("invalid email error = %v, want %v", err, ErrInvalidEmail)
	}
	if _, err := service.Register(context.Background(), email, "short", string(RoleCustomer)); !errors.Is(err, ErrInvalidPassword) {
		t.Fatalf("invalid password error = %v, want %v", err, ErrInvalidPassword)
	}
	if repository.userCount() != 0 {
		t.Fatalf("invalid registration created %d users", repository.userCount())
	}
}

func TestLoginUsesSameErrorForUnknownAndWrongPassword(t *testing.T) {
	service, _, password := newTestService(t)
	email := randomTestString(t, 12) + "@example.test"
	if _, err := service.Register(context.Background(), email, password, string(RoleRestaurant)); err != nil {
		t.Fatalf("register user: %v", err)
	}

	_, unknownEmailErr := service.Login(context.Background(), "missing@example.test", password)
	_, wrongPasswordErr := service.Login(context.Background(), email, randomTestString(t, 24))
	if !errors.Is(unknownEmailErr, ErrInvalidCredentials) || !errors.Is(wrongPasswordErr, ErrInvalidCredentials) {
		t.Fatalf("login errors = (%v, %v), want same invalid-credentials error", unknownEmailErr, wrongPasswordErr)
	}
	if unknownEmailErr != wrongPasswordErr {
		t.Fatalf("login error values differ: unknown=%v wrong-password=%v", unknownEmailErr, wrongPasswordErr)
	}
}

func TestParseTokenRejectsExpiredAndWrongAlgorithm(t *testing.T) {
	service, _, _ := newTestService(t)
	baseClaims := func(expiresAt time.Time) Claims {
		return Claims{
			Role: RoleRider,
			RegisteredClaims: jwt.RegisteredClaims{
				Subject:   "42",
				IssuedAt:  jwt.NewNumericDate(time.Now().Add(-time.Hour)),
				ExpiresAt: jwt.NewNumericDate(expiresAt),
			},
		}
	}
	expiredToken := jwt.NewWithClaims(jwt.SigningMethodHS256, baseClaims(time.Now().Add(-time.Minute)))
	expiredString, err := expiredToken.SignedString(service.jwtSecret)
	if err != nil {
		t.Fatalf("sign expired test token: %v", err)
	}
	if _, err := service.ParseToken(expiredString); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("expired token error = %v, want %v", err, ErrInvalidToken)
	}

	wrongAlgorithmToken := jwt.NewWithClaims(jwt.SigningMethodHS384, baseClaims(time.Now().Add(time.Hour)))
	wrongAlgorithmString, err := wrongAlgorithmToken.SignedString(service.jwtSecret)
	if err != nil {
		t.Fatalf("sign wrong-algorithm token: %v", err)
	}
	if _, err := service.ParseToken(wrongAlgorithmString); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("wrong-algorithm token error = %v, want %v", err, ErrInvalidToken)
	}
}

func TestSeedAdminIsIdempotent(t *testing.T) {
	service, repository, password := newTestService(t)
	email := randomTestString(t, 12) + "@example.test"

	if err := service.SeedAdmin(context.Background(), email, password); err != nil {
		t.Fatalf("seed admin: %v", err)
	}
	if err := service.SeedAdmin(context.Background(), email, password); err != nil {
		t.Fatalf("seed admin a second time: %v", err)
	}
	if repository.userCount() != 1 {
		t.Fatalf("user count after repeated seed = %d, want 1", repository.userCount())
	}
	user, err := repository.GetUserByEmail(context.Background(), email)
	if err != nil || user.Role != RoleAdmin {
		t.Fatalf("seeded user = (%+v, %v), want admin", user, err)
	}
}

func newTestService(t *testing.T) (*Service, *memoryUserRepository, string) {
	t.Helper()
	repository := &memoryUserRepository{users: make(map[string]User)}
	service, err := NewService(repository, randomTestString(t, 32))
	if err != nil {
		t.Fatalf("create auth service: %v", err)
	}
	return service, repository, randomTestString(t, 24)
}

func randomTestString(t *testing.T, byteCount int) string {
	t.Helper()
	value := make([]byte, byteCount)
	if _, err := rand.Read(value); err != nil {
		t.Fatalf("generate test data: %v", err)
	}
	return hex.EncodeToString(value)
}

type memoryUserRepository struct {
	mu     sync.Mutex
	users  map[string]User
	nextID int64
}

func (repository *memoryUserRepository) CreateUser(_ context.Context, email, passwordHash string, role Role) (User, error) {
	repository.mu.Lock()
	defer repository.mu.Unlock()

	email = strings.ToLower(email)
	if _, exists := repository.users[email]; exists {
		return User{}, ErrEmailExists
	}
	repository.nextID++
	user := User{
		ID:           repository.nextID,
		Email:        email,
		PasswordHash: passwordHash,
		Role:         role,
	}
	repository.users[email] = user
	return user, nil
}

func (repository *memoryUserRepository) CreateRider(ctx context.Context, email, passwordHash string, capacity int) (User, error) {
	return repository.CreateUser(ctx, email, passwordHash, RoleRider)
}

func (repository *memoryUserRepository) GetUserByEmail(_ context.Context, email string) (User, error) {
	repository.mu.Lock()
	defer repository.mu.Unlock()

	user, exists := repository.users[strings.ToLower(email)]
	if !exists {
		return User{}, ErrUserNotFound
	}
	return user, nil
}

func (repository *memoryUserRepository) SeedAdmin(_ context.Context, email, passwordHash string) error {
	repository.mu.Lock()
	defer repository.mu.Unlock()

	email = strings.ToLower(email)
	if existing, exists := repository.users[email]; exists {
		if existing.Role != RoleAdmin {
			return ErrAdminConflict
		}
		return nil
	}
	repository.nextID++
	repository.users[email] = User{
		ID:           repository.nextID,
		Email:        email,
		PasswordHash: passwordHash,
		Role:         RoleAdmin,
	}
	return nil
}

func (repository *memoryUserRepository) userCount() int {
	repository.mu.Lock()
	defer repository.mu.Unlock()
	return len(repository.users)
}
