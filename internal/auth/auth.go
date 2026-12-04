// Package auth authenticates callers and authorizes scopes.
//
// The local profile uses opaque bearer tokens mapped to principals. Only the
// SHA-256 of each token is configured (never the token itself), so a leaked
// configuration file does not leak credentials. Lookup is by hash, which also
// avoids timing differences in string comparison. Tokens are never logged.
//
// Tenant identity always comes from the principal, never from request bodies.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/M-amir1998/StreamForge/internal/event"
)

// Scope is a permission.
type Scope string

// Scopes.
const (
	ScopeIngest Scope = "ingest"
	ScopeQuery  Scope = "query"
	ScopeAdmin  Scope = "admin" // replay, DLQ operations
)

// Principal is an authenticated caller bound to exactly one tenant.
type Principal struct {
	Subject  string
	TenantID string
	Scopes   []Scope
}

// Has reports whether the principal holds scope s.
func (p Principal) Has(s Scope) bool { return slices.Contains(p.Scopes, s) }

// Errors.
var (
	ErrUnauthenticated = errors.New("auth: missing or invalid credentials")
	ErrForbidden       = errors.New("auth: insufficient scope")
)

// Authenticator validates a bearer token.
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (Principal, error)
}

// TokenEntry configures one token (by hash).
type TokenEntry struct {
	TokenSHA256 string   `json:"token_sha256"`
	Subject     string   `json:"subject"`
	TenantID    string   `json:"tenant_id"`
	Scopes      []string `json:"scopes"`
}

// StaticTokens is an immutable hash → principal table.
type StaticTokens struct {
	byHash map[[32]byte]Principal
}

// MaxTokenLen bounds accepted bearer tokens.
const MaxTokenLen = 512

// NewStaticTokens validates entries.
func NewStaticTokens(entries []TokenEntry) (*StaticTokens, error) {
	st := &StaticTokens{byHash: map[[32]byte]Principal{}}
	for i, e := range entries {
		raw, err := hex.DecodeString(e.TokenSHA256)
		if err != nil || len(raw) != 32 {
			return nil, fmt.Errorf("auth: entry %d: token_sha256 must be 64 hex chars", i)
		}
		if err := event.CheckTenantID(e.TenantID); err != nil {
			return nil, fmt.Errorf("auth: entry %d: %w", i, err)
		}
		if err := event.CheckIdentifier("subject", e.Subject, 128); err != nil {
			return nil, fmt.Errorf("auth: entry %d: %w", i, err)
		}
		if len(e.Scopes) == 0 {
			return nil, fmt.Errorf("auth: entry %d: no scopes", i)
		}
		p := Principal{Subject: e.Subject, TenantID: e.TenantID}
		for _, s := range e.Scopes {
			switch Scope(s) {
			case ScopeIngest, ScopeQuery, ScopeAdmin:
				p.Scopes = append(p.Scopes, Scope(s))
			default:
				return nil, fmt.Errorf("auth: entry %d: unknown scope %q", i, s)
			}
		}
		var k [32]byte
		copy(k[:], raw)
		if _, dup := st.byHash[k]; dup {
			return nil, fmt.Errorf("auth: entry %d: duplicate token", i)
		}
		st.byHash[k] = p
	}
	return st, nil
}

// LoadTokenFile reads a JSON array of TokenEntry from a file (mounted secret).
func LoadTokenFile(path string) (*StaticTokens, error) {
	b, err := os.ReadFile(path) //nolint:gosec // operator-configured secret path
	if err != nil {
		return nil, fmt.Errorf("auth: read token file: %w", err)
	}
	if len(b) > 4<<20 {
		return nil, errors.New("auth: token file too large")
	}
	var entries []TokenEntry
	if err := event.DecodeStrict(b, &entries); err != nil {
		return nil, fmt.Errorf("auth: token file: %w", err)
	}
	return NewStaticTokens(entries)
}

// Authenticate implements Authenticator.
func (s *StaticTokens) Authenticate(_ context.Context, token string) (Principal, error) {
	if token == "" || len(token) > MaxTokenLen {
		return Principal{}, ErrUnauthenticated
	}
	p, ok := s.byHash[sha256.Sum256([]byte(token))]
	if !ok {
		return Principal{}, ErrUnauthenticated
	}
	return p, nil
}

// BearerToken extracts the token from an Authorization header value.
func BearerToken(header string) (string, bool) {
	const prefix = "Bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return "", false
	}
	return strings.TrimSpace(header[len(prefix):]), true
}

// GenerateToken returns a new random token (256 bits, URL-safe) and its SHA-256 hex.
func GenerateToken() (token, hashHex string, err error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", "", err
	}
	token = "sf_" + base64.RawURLEncoding.EncodeToString(b[:])
	sum := sha256.Sum256([]byte(token))
	return token, hex.EncodeToString(sum[:]), nil
}

type ctxKey struct{}

// WithPrincipal stores p in ctx.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, ctxKey{}, p)
}

// FromContext returns the principal stored in ctx.
func FromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(ctxKey{}).(Principal)
	return p, ok
}
