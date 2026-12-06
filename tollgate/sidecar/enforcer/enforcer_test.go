package enforcer

import (
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/auth"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/usage"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
)

type failingUsageSink struct {
	err error
}

func (f failingUsageSink) Record(usage.EventRecord) error { return f.err }

type unhealthyUsageSink struct {
	failingUsageSink
	healthy bool
}

func (u unhealthyUsageSink) Healthy() bool { return u.healthy }

func TestEnforcerRejectsCriticalUsagePersistenceErrorAndStalePolicy(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	verifier := auth.NewVerifier("", "https://arbiter.sentinel.local", "sentinel-api", nil)
	verifier.SetKeysForTest(map[string]*rsa.PublicKey{"k1": &priv.PublicKey})

	baseTime := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	clk := tokenbucket.NewFakeClock(baseTime)

	cache := policy.NewCache()
	cache.ApplySnapshot(&sentinelv1.PolicySnapshot{
		SnapshotSequence: 1,
		Tenants: []*sentinelv1.TenantSummary{
			{TenantId: "t1", Name: "acme", Status: sentinelv1.TenantStatus_TENANT_STATUS_ACTIVE, Version: 1},
		},
		Routes: []*sentinelv1.RouteSpec{
			{RouteId: "r1", TenantId: "t1", Method: "GET", PathPattern: "/api/*", UpstreamUrl: "http://upstream:8085", Priority: 1, Enabled: true, Version: 1},
		},
		Policies: []*sentinelv1.PolicySpec{
			{PolicyId: "p1", TenantId: "t1", RouteId: "r1", RequestsPerSecond: 100, BurstCapacity: 10, QuotaLimit: 10, QuotaWindowSeconds: 60, EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT, RequestCost: 1, Priority: 1, Enabled: true, Version: 1},
		},
	}, baseTime)

	eng := tokenbucket.NewEngine(tokenbucket.WithClock(clk))
	eng.UpsertLease(
		tokenbucket.BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"},
		policy.ToRateConfig(cache.ActivePolicies()[0]),
		tokenbucket.LeaseState{
			LeaseID: "l1", PolicyID: "p1", PolicyVersion: 1, FencingToken: 1,
			WindowStart: baseTime, WindowEnd: baseTime.Add(time.Minute), ExpiresAt: baseTime.Add(time.Minute),
			Allocated: 10, EnforcementMode: tokenbucket.ModeStrict,
		},
	)

	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": "https://arbiter.sentinel.local", "aud": []string{"sentinel-api"},
		"tenant_id": "t1", "client_id": "c1", "jti": "j1",
		"exp": baseTime.Add(time.Hour).Unix(),
	})
	tok.Header["kid"] = "k1"
	tokStr, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}

	// Defect 10: Arbitrary IO error (NOT ErrSpoolFull) must fail closed on critical event!
	enfFailIO := NewEnforcer(verifier, cache, eng, nil, failingUsageSink{err: errors.New("disk I/O error")}, clk, WithMaxPolicyStaleness(5*time.Minute))
	out := enfFailIO.Authorize(RequestInput{Method: "GET", Path: "/api/orders", Authorization: "Bearer " + tokStr})
	if out.Allowed || out.StatusCode != http.StatusServiceUnavailable || out.ErrorCode != "USAGE_PERSISTENCE_FAILED" {
		t.Fatalf("defect 10 regression: expected 503 USAGE_PERSISTENCE_FAILED, got %+v", out)
	}

	// Unhealthy spool storage must fail closed immediately before consuming quota!
	enfUnhealthy := NewEnforcer(verifier, cache, eng, nil, unhealthyUsageSink{healthy: false}, clk, WithMaxPolicyStaleness(5*time.Minute))
	outUnhealthy := enfUnhealthy.Authorize(RequestInput{Method: "GET", Path: "/api/orders", Authorization: "Bearer " + tokStr})
	if outUnhealthy.Allowed || outUnhealthy.StatusCode != http.StatusServiceUnavailable || outUnhealthy.ErrorCode != "USAGE_PERSISTENCE_FAILED" {
		t.Fatalf("expected 503 USAGE_PERSISTENCE_FAILED on unhealthy storage, got %+v", outUnhealthy)
	}

	// Defect 16: Advance past max policy staleness -> fail closed with 503 POLICY_STALE!
	clk.Advance(6 * time.Minute)
	outStale := enfFailIO.Authorize(RequestInput{Method: "GET", Path: "/api/orders", Authorization: "Bearer " + tokStr})
	if outStale.Allowed || outStale.StatusCode != http.StatusServiceUnavailable || outStale.ErrorCode != "POLICY_STALE" {
		t.Fatalf("defect 16 regression: expected 503 POLICY_STALE, got %+v", outStale)
	}
}
