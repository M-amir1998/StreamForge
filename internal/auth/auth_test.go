package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func hash(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }

func TestStaticTokens(t *testing.T) {
	st, err := NewStaticTokens([]TokenEntry{{TokenSHA256: hash("secret-a"), Subject: "svc", TenantID: "tenant-a", Scopes: []string{"ingest", "query"}}})
	if err != nil {
		t.Fatal(err)
	}
	p, err := st.Authenticate(context.Background(), "secret-a")
	if err != nil || p.TenantID != "tenant-a" || !p.Has(ScopeQuery) || p.Has(ScopeAdmin) {
		t.Fatalf("%+v %v", p, err)
	}
	for _, bad := range []string{"", "secret-b", "SECRET-A", strings.Repeat("x", MaxTokenLen+1)} {
		if _, err := st.Authenticate(context.Background(), bad); !errors.Is(err, ErrUnauthenticated) {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestTokenEntryValidation(t *testing.T) {
	good := TokenEntry{TokenSHA256: hash("x"), Subject: "s", TenantID: "t", Scopes: []string{"ingest"}}
	mut := []func(*TokenEntry){
		func(e *TokenEntry) { e.TokenSHA256 = "plaintext-token" },
		func(e *TokenEntry) { e.TenantID = "Bad" },
		func(e *TokenEntry) { e.Scopes = nil },
		func(e *TokenEntry) { e.Scopes = []string{"root"} },
	}
	for i, m := range mut {
		e := good
		m(&e)
		if _, err := NewStaticTokens([]TokenEntry{e}); err == nil {
			t.Errorf("mutation %d accepted", i)
		}
	}
	if _, err := NewStaticTokens([]TokenEntry{good, good}); err == nil {
		t.Error("duplicate token accepted")
	}
}

func TestGenerateAndLoad(t *testing.T) {
	tok, h, err := GenerateToken()
	if err != nil || !strings.HasPrefix(tok, "sf_") || hash(tok) != h {
		t.Fatalf("%q %q %v", tok, h, err)
	}
	path := filepath.Join(t.TempDir(), "tokens.json")
	if err := os.WriteFile(path, []byte(`[{"token_sha256":"`+h+`","subject":"cli","tenant_id":"tenant-z","scopes":["admin"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := LoadTokenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := st.Authenticate(context.Background(), tok); err != nil || p.TenantID != "tenant-z" {
		t.Fatal(err)
	}
}

func TestBearerToken(t *testing.T) {
	cases := map[string]string{"Bearer abc": "abc", "bearer abc": "abc", "Basic abc": "", "Bearer ": "", "": ""}
	for in, want := range cases {
		got, ok := BearerToken(in)
		if got != want || ok != (want != "") {
			t.Errorf("%q -> %q %v", in, got, ok)
		}
	}
}
