package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/prometheus/client_golang/prometheus"
	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/gossip"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/auth"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/enforcer"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/usage"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
)

func TestSidecarAuthorizeHealthReadyAndMetricsEndpoints(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{
				{
					"kty": "RSA",
					"kid": "kid-1",
					"use": "sig",
					"alg": "RS256",
					"n":   base64.RawURLEncoding.EncodeToString(priv.N.Bytes()),
					"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.E)).Bytes()),
				},
			},
		})
	}))
	defer jwksSrv.Close()

	verifier := auth.NewVerifier(jwksSrv.URL, "https://arbiter.sentinel.local", "sentinel-api", jwksSrv.Client())
	if err := verifier.RefreshJWKS(context.Background()); err != nil {
		t.Fatalf("RefreshJWKS failed: %v", err)
	}
	now := time.Now().UTC()

	cache := policy.NewCache()
	engine := tokenbucket.NewEngine()
	reg := prometheus.NewRegistry()
	handler := buildSidecarHandler(
		enforcer.NewEnforcer(
			verifier, cache, engine, nil,
			usage.NewReporter(mustSpool(t), nil, "sidecar-1", 1, 10, time.Second),
			tokenbucket.RealClock{},
		),
		cache,
		reg,
		time.Minute,
	)

	// 1. /healthz returns 200 UP; /readyz returns 503 BEFORE policy sync
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("expected 200 /healthz, got %d", res.Code)
	}

	res = httptest.NewRecorder()
	handler.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 /readyz prior to sync, got %d", res.Code)
	}

	// 2. Sync policy + install lease + verify /readyz turns 200 READY
	spec := &sentinelv1.PolicySpec{
		PolicyId: "p-sc", TenantId: "tenant-1", RouteId: "r-sc",
		RequestsPerSecond: 100, BurstCapacity: 10, QuotaLimit: 2,
		QuotaWindowSeconds: 60, EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT,
		RequestCost: 1, Enabled: true, Version: 1,
	}
	cache.ApplySnapshot(&sentinelv1.PolicySnapshot{
		SnapshotSequence: 1,
		Tenants:          []*sentinelv1.TenantSummary{{TenantId: "tenant-1", Name: "acme", Status: sentinelv1.TenantStatus_TENANT_STATUS_ACTIVE}},
		Routes:           []*sentinelv1.RouteSpec{{RouteId: "r-sc", TenantId: "tenant-1", Method: "GET", PathPattern: "/api/v1/items/*", UpstreamUrl: "http://upstream:8085", Enabled: true}},
		Policies:         []*sentinelv1.PolicySpec{spec},
	}, now)
	engine.UpsertLease(
		tokenbucket.BucketKey{TenantID: "tenant-1", PolicyID: "p-sc", RouteID: "r-sc"},
		policy.ToRateConfig(spec),
		tokenbucket.LeaseState{
			LeaseID: "lease-sc", PolicyID: "p-sc", PolicyVersion: 1, FencingToken: 1,
			WindowStart: now.Add(-10 * time.Second), WindowEnd: now.Add(50 * time.Second),
			ExpiresAt: now.Add(30 * time.Second), Allocated: 2, EnforcementMode: tokenbucket.ModeStrict,
		},
	)

	res = httptest.NewRecorder()
	handler.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("expected 200 /readyz after sync, got %d", res.Code)
	}

	// Sign RS256 token for tenant-1
	signed := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":       "https://arbiter.sentinel.local",
		"sub":       "cli-sc",
		"aud":       []string{"sentinel-api"},
		"jti":       "jti-sc-1",
		"client_id": "cli-sc",
		"tenant_id": "tenant-1",
		"iat":       now.Unix(),
		"exp":       now.Add(5 * time.Minute).Unix(),
	})
	signed.Header["kid"] = "kid-1"
	tok, err := signed.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}

	// 3. First 2 /v1/authorize calls succeed (200 with X-Sentinel-Upstream-Url); 3rd returns 429
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodGet, "/v1/authorize", nil)
		req.Header.Set("X-Original-Method", "GET")
		req.Header.Set("X-Original-Uri", "/api/v1/items/42")
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if i < 2 {
			if rec.Code != http.StatusOK {
				t.Fatalf("call %d expected 200, got %d body=%s", i, rec.Code, rec.Body.String())
			}
			if rec.Header().Get("X-Sentinel-Upstream-Url") != "http://upstream:8085" {
				t.Fatalf("missing X-Sentinel-Upstream-Url header: %v", rec.Header())
			}
		} else if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("call %d expected 429, got %d body=%s", i, rec.Code, rec.Body.String())
		}
	}

	// 4. /metrics exposes Prometheus counters
	mRec := httptest.NewRecorder()
	handler.ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	mBody, _ := io.ReadAll(mRec.Body)
	if mRec.Code != http.StatusOK || !strings.Contains(string(mBody), "sentinel_sidecar_authorize_requests_total") {
		t.Fatalf("expected Prometheus metrics output, status=%d body=%s", mRec.Code, string(mBody))
	}

	// 5. /readyz fails closed (503) when spool storage reports unhealthy
	unhealthyHandler := buildSidecarHandler(
		enforcer.NewEnforcer(verifier, cache, engine, nil, nil, tokenbucket.RealClock{}),
		cache,
		nil,
		time.Minute,
		func() bool { return false },
	)
	uRec := httptest.NewRecorder()
	unhealthyHandler.ServeHTTP(uRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if uRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 /readyz when storage unhealthy, got %d", uRec.Code)
	}
}

func mustSpool(t *testing.T) *usage.Spool {
	t.Helper()
	sp, err := usage.NewSpool(filepath.Join(t.TempDir(), "spool"), "sidecar-1", 1, 1024*1024, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sp.Close() })
	return sp
}

func TestSidecarHealthcheckWithHTTPSAndMTLS(t *testing.T) {
	dir := t.TempDir()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Sidecar-Test-CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true,
	}
	caDER, _ := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	caCert, _ := x509.ParseCertificate(caDER)
	caPath := filepath.Join(dir, "ca.crt")
	_ = os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644)

	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "tollgate-sidecar"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, DNSNames: []string{"localhost", "tollgate-sidecar"},
	}
	leafDER, _ := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	leafPKCS8, _ := x509.MarshalPKCS8PrivateKey(leafKey)
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	_ = os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o644)
	_ = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: leafPKCS8}), 0o600)

	cache := policy.NewCache()
	now := time.Now().UTC()
	cache.ApplySnapshot(&sentinelv1.PolicySnapshot{SnapshotSequence: 1}, now)

	tlsCfg, err := gossip.BuildHTTPServerTLS(certPath, keyPath, caPath)
	if err != nil {
		t.Fatalf("BuildHTTPServerTLS failed: %v", err)
	}
	srv := &http.Server{
		Handler:   buildSidecarHandler(enforcer.NewEnforcer(nil, cache, tokenbucket.NewEngine(), nil, nil, tokenbucket.RealClock{}), cache, nil, time.Minute),
		TLSConfig: tlsCfg,
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() { _ = srv.ServeTLS(lis, "", "") }()
	defer srv.Close()

	// Without client cert under RequireAndVerifyClientCert -> healthcheck MUST fail.
	if err := gossip.ProbeReadyz(context.Background(), lis.Addr().String(), "8082", true, caPath, "", ""); err == nil {
		t.Fatal("expected HTTPS healthcheck without client cert to fail against mTLS sidecar")
	}
	if err := gossip.ProbeReadyz(context.Background(), lis.Addr().String(), "8082", false, "", "", ""); err == nil {
		t.Fatal("expected plain HTTP healthcheck to fail against mTLS sidecar")
	}
	// With matching CA + mTLS client cert -> healthcheck MUST pass with HTTP 200.
	if err := gossip.ProbeReadyz(context.Background(), lis.Addr().String(), "8082", true, caPath, certPath, keyPath); err != nil {
		t.Fatalf("expected mTLS sidecar healthcheck to pass, got %v", err)
	}
}
