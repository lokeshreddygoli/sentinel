package proxy_test

import (
	"crypto/rand"
	"crypto/rsa"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/sentinel-platform/sentinel/tollgate/gateway/proxy"
	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/auth"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/enforcer"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/usage"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
)

func setupBenchGateway(b *testing.B, quotaLimit int64) (http.Handler, string, func()) {
	b.Helper()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))

	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		b.Fatal(err)
	}
	verifier := auth.NewVerifier("", "https://arbiter.sentinel.local", "sentinel-api", nil)
	verifier.SetKeysForTest(map[string]*rsa.PublicKey{"k1": &priv.PublicKey})

	now := time.Now().UTC()
	cache := policy.NewCache()
	cache.ApplySnapshot(&sentinelv1.PolicySnapshot{
		SnapshotSequence: 1,
		Tenants: []*sentinelv1.TenantSummary{
			{TenantId: "tenant-1", Name: "bench", Status: sentinelv1.TenantStatus_TENANT_STATUS_ACTIVE, Version: 1},
		},
		Routes: []*sentinelv1.RouteSpec{
			{RouteId: "route-1", TenantId: "tenant-1", Method: "GET", PathPattern: "/api/v1/perf/*", UpstreamUrl: upstream.URL, Priority: 10, Enabled: true, Version: 1},
		},
		Policies: []*sentinelv1.PolicySpec{
			{
				PolicyId:           "pol-1",
				TenantId:           "tenant-1",
				RouteId:            "route-1",
				RequestsPerSecond:  1_000_000,
				BurstCapacity:      1_000_000,
				QuotaLimit:         quotaLimit,
				QuotaWindowSeconds: 300,
				EnforcementMode:    sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5,
				RequestCost:        1,
				Priority:           10,
				Enabled:            true,
				Version:            1,
			},
		},
	}, now)

	engine := tokenbucket.NewEngine()
	key := tokenbucket.BucketKey{TenantID: "tenant-1", PolicyID: "pol-1", RouteID: "route-1"}
	cfg := policy.ToRateConfig(cache.ActivePolicies()[0])
	if quotaLimit > 0 {
		engine.UpsertLease(key, cfg, tokenbucket.LeaseState{
			LeaseID:         "lease-bench",
			PolicyID:        "pol-1",
			PolicyVersion:   1,
			FencingToken:    1,
			WindowStart:     now.Add(-time.Minute),
			WindowEnd:       now.Add(4 * time.Minute),
			ExpiresAt:       now.Add(4 * time.Minute),
			Allocated:       quotaLimit,
			EnforcementMode: tokenbucket.ModeBounded5,
		})
	}

	spool, err := usage.NewSpool(b.TempDir(), "gw-bench", 1, 64*1024*1024, true)
	if err != nil {
		b.Fatal(err)
	}
	reporter := usage.NewReporter(spool, nil, "gw-bench", 1, 50, 500*time.Millisecond)
	enf := enforcer.NewEnforcer(verifier, cache, engine, nil, reporter, tokenbucket.RealClock{})
	srv := proxy.NewServer(enf, cache, proxy.Config{
		TrustedUpstreamHosts: []string{"127.0.0.1", "localhost"},
	}, slog.New(slog.NewJSONHandler(io.Discard, nil)))

	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":       "https://arbiter.sentinel.local",
		"aud":       []string{"sentinel-api"},
		"jti":       "jti-bench",
		"tenant_id": "tenant-1",
		"client_id": "client-bench",
		"exp":       now.Add(10 * time.Minute).Unix(),
	})
	tok.Header["kid"] = "k1"
	jwtStr, err := tok.SignedString(priv)
	if err != nil {
		b.Fatal(err)
	}

	return srv.Handler(), "Bearer " + jwtStr, func() {
		_ = spool.Close()
		upstream.Close()
	}
}

func BenchmarkProxyAllow200WithSpool(b *testing.B) {
	handler, authHdr, cleanup := setupBenchGateway(b, 10_000_000)
	defer cleanup()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/perf/1", nil)
			req.Header.Set("Authorization", authHdr)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("expected 200, got %d", rec.Code)
			}
		}
	})
}

func BenchmarkProxyDeny429WithSpool(b *testing.B) {
	handler, authHdr, cleanup := setupBenchGateway(b, 0)
	defer cleanup()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/perf/1", nil)
			req.Header.Set("Authorization", authHdr)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusTooManyRequests {
				b.Fatalf("expected 429, got %d", rec.Code)
			}
		}
	})
}
