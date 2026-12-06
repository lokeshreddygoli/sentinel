package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestJWKSRefreshAndRS256Validation(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	kid := "sentinel-test-k1"
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{
				{
					"kty": "RSA",
					"kid": kid,
					"use": "sig",
					"alg": "RS256",
					"n":   base64.RawURLEncoding.EncodeToString(priv.N.Bytes()),
					"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.E)).Bytes()),
				},
			},
		})
	}))
	defer jwksSrv.Close()

	verifier := NewVerifier(jwksSrv.URL, "https://arbiter.sentinel.local", "sentinel-api", jwksSrv.Client())
	if err := verifier.RefreshJWKS(context.Background()); err != nil {
		t.Fatalf("RefreshJWKS failed: %v", err)
	}

	sign := func(claims jwt.MapClaims, method jwt.SigningMethod) string {
		tok := jwt.NewWithClaims(method, claims)
		tok.Header["kid"] = kid
		s, err := tok.SignedString(priv)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	now := time.Now()
	validTok := sign(jwt.MapClaims{
		"iss":       "https://arbiter.sentinel.local",
		"aud":       []string{"sentinel-api"},
		"jti":       "jti-123",
		"tenant_id": "t-1",
		"client_id": "sc_1",
		"roles":     []string{"API_CLIENT"},
		"exp":       now.Add(5 * time.Minute).Unix(),
		"iat":       now.Unix(),
	}, jwt.SigningMethodRS256)

	got, err := verifier.VerifyAuthorizationHeader("Bearer " + validTok)
	if err != nil {
		t.Fatalf("expected valid token, got err: %v", err)
	}
	if got.TenantID != "t-1" || got.ClientID != "sc_1" || got.JTI != "jti-123" {
		t.Fatalf("unexpected claims: %+v", got)
	}

	// Expired token must fail closed
	expiredTok := sign(jwt.MapClaims{
		"iss":       "https://arbiter.sentinel.local",
		"aud":       []string{"sentinel-api"},
		"tenant_id": "t-1",
		"exp":       now.Add(-5 * time.Minute).Unix(),
	}, jwt.SigningMethodRS256)
	if _, err := verifier.VerifyToken(expiredTok); err == nil {
		t.Fatal("expected expired token to fail")
	}

	// Missing tenant_id must fail closed
	noTenantTok := sign(jwt.MapClaims{
		"iss": "https://arbiter.sentinel.local",
		"aud": []string{"sentinel-api"},
		"exp": now.Add(5 * time.Minute).Unix(),
	}, jwt.SigningMethodRS256)
	if _, err := verifier.VerifyToken(noTenantTok); err == nil {
		t.Fatal("expected missing tenant_id to fail")
	}
}

func TestNewVerifierWithTLSRejectsInsecureHTTPAndPinsCA(t *testing.T) {
	if _, err := NewVerifierWithTLS("http://arbiter:8080/oauth2/jwks", "https://arbiter.sentinel.local", "sentinel-api", "", false); err == nil {
		t.Fatal("expected HTTP JWKS URL rejected when allowInsecureHTTP=false")
	}

	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{{
				"kty": "RSA", "kid": "tls-k1", "use": "sig", "alg": "RS256",
				"n": base64.RawURLEncoding.EncodeToString(priv.N.Bytes()),
				"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.E)).Bytes()),
			}},
		})
	}))
	defer tlsSrv.Close()

	// Without pinned CA, self-signed TLS server must fail verification.
	unpinned, err := NewVerifierWithTLS(tlsSrv.URL, "https://arbiter.sentinel.local", "sentinel-api", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := unpinned.RefreshJWKS(context.Background()); err == nil {
		t.Fatal("expected untrusted self-signed JWKS TLS server to fail verification")
	}

	// Write server's leaf cert to temp CA PEM file -> pinned TLS verifier succeeds.
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsSrv.Certificate().Raw})
	caPath := filepath.Join(t.TempDir(), "jwks-ca.pem")
	if err := os.WriteFile(caPath, caPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	pinned, err := NewVerifierWithTLS(tlsSrv.URL, "https://arbiter.sentinel.local", "sentinel-api", caPath, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := pinned.RefreshJWKS(context.Background()); err != nil {
		t.Fatalf("expected pinned HTTPS JWKS fetch to succeed, got %v", err)
	}
}
