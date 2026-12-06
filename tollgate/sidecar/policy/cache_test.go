package policy

import (
	"testing"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRouteMatchAndPolicyResolutionPrecedence(t *testing.T) {
	c := NewCache()
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

	c.ApplySnapshot(&sentinelv1.PolicySnapshot{
		SnapshotSequence: 5,
		Tenants: []*sentinelv1.TenantSummary{
			{TenantId: "t1", Name: "acme", Status: sentinelv1.TenantStatus_TENANT_STATUS_ACTIVE, Version: 1},
		},
		Routes: []*sentinelv1.RouteSpec{
			{RouteId: "r-any", TenantId: "t1", Method: "ANY", PathPattern: "/api/v1/*", UpstreamUrl: "http://upstream:8085", Priority: 1, Enabled: true, Version: 1},
			{RouteId: "r-prefix", TenantId: "t1", Method: "GET", PathPattern: "/api/v1/orders/*", UpstreamUrl: "http://upstream:8085", Priority: 10, Enabled: true, Version: 1},
			{RouteId: "r-exact", TenantId: "t1", Method: "GET", PathPattern: "/api/v1/orders/summary", UpstreamUrl: "http://upstream:8085", Priority: 100, Enabled: true, Version: 1},
		},
		Policies: []*sentinelv1.PolicySpec{
			{PolicyId: "p-default", TenantId: "t1", RouteId: "", RequestsPerSecond: 50, BurstCapacity: 50, QuotaLimit: 500, QuotaWindowSeconds: 60, EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT, RequestCost: 1, Priority: 10, Enabled: true, Version: 1},
			{PolicyId: "p-route", TenantId: "t1", RouteId: "r-prefix", RequestsPerSecond: 10, BurstCapacity: 10, QuotaLimit: 5, QuotaWindowSeconds: 60, EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT, RequestCost: 1, Priority: 50, Enabled: true, Version: 1},
		},
	}, now)

	route, ok := c.MatchRoute("t1", "GET", "/api/v1/orders/summary")
	if !ok || route.RouteId != "r-exact" {
		t.Fatalf("expected r-exact, got %v %v", ok, route)
	}
	pol, ok := c.ResolvePolicy("t1", route.RouteId, now)
	if !ok || pol.PolicyId != "p-default" {
		t.Fatalf("expected fallback p-default for r-exact, got %v %v", ok, pol)
	}

	route2, ok := c.MatchRoute("t1", "GET", "/api/v1/orders/42")
	if !ok || route2.RouteId != "r-prefix" {
		t.Fatalf("expected r-prefix, got %v %v", ok, route2)
	}
	pol2, ok := c.ResolvePolicy("t1", route2.RouteId, now)
	if !ok || pol2.PolicyId != "p-route" {
		t.Fatalf("expected route-specific p-route, got %v %v", ok, pol2)
	}
}

// Regression test for Defects 15 & 16:
// Stale sequences, sequence gaps, deleted-entry resurrection tombstones, and bounded policy staleness.
func TestSequenceGapDeletedTombstonesAndBoundedStaleness(t *testing.T) {
	c := NewCache()
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

	c.ApplyStreamResponse(&sentinelv1.StreamPoliciesResponse{
		Sequence: 10,
		Payload: &sentinelv1.StreamPoliciesResponse_PolicyDelta{
			PolicyDelta: &sentinelv1.PolicyDelta{
				Policy: &sentinelv1.PolicySpec{
					PolicyId: "p1", TenantId: "t1", RequestsPerSecond: 20, BurstCapacity: 20, QuotaLimit: 100, QuotaWindowSeconds: 60, Enabled: true, Version: 3,
				},
			},
		},
	}, now)

	// Delete policy at seq 11, version 4
	resDel := c.ApplyStreamResponse(&sentinelv1.StreamPoliciesResponse{
		Sequence: 11,
		Payload: &sentinelv1.StreamPoliciesResponse_PolicyDelta{
			PolicyDelta: &sentinelv1.PolicyDelta{
				Deleted: true,
				Policy: &sentinelv1.PolicySpec{
					PolicyId: "p1", TenantId: "t1", Version: 4,
				},
			},
		},
	}, now)
	if resDel.GapDetected || resDel.StaleIgnored {
		t.Fatalf("unexpected flags on contiguous delete: %+v", resDel)
	}

	// Stale snapshot (seq 10, version 3) or out-of-order delta must NEVER resurrect deleted p1!
	c.ApplySnapshot(&sentinelv1.PolicySnapshot{
		SnapshotSequence: 10,
		Policies: []*sentinelv1.PolicySpec{
			{PolicyId: "p1", TenantId: "t1", RequestsPerSecond: 20, BurstCapacity: 20, QuotaLimit: 100, QuotaWindowSeconds: 60, Enabled: true, Version: 3},
		},
	}, now)
	if _, ok := c.ResolvePolicy("t1", "", now); ok {
		t.Fatal("defect 15 regression: deleted policy was resurrected by stale snapshot")
	}

	// Sequence jump 11 -> 15 must report GapDetected
	resGap := c.ApplyStreamResponse(&sentinelv1.StreamPoliciesResponse{
		Sequence: 15,
		Payload: &sentinelv1.StreamPoliciesResponse_PolicyDelta{
			PolicyDelta: &sentinelv1.PolicyDelta{
				Policy: &sentinelv1.PolicySpec{
					PolicyId: "p2", TenantId: "t1", RequestsPerSecond: 20, BurstCapacity: 20, QuotaLimit: 200, QuotaWindowSeconds: 60, Enabled: true, Version: 1,
				},
			},
		},
	}, now)
	if !resGap.GapDetected {
		t.Fatal("defect 15 regression: expected GapDetected on sequence jump 11 -> 15")
	}

	// Older sequence 12 must be rejected as stale
	resStale := c.ApplyStreamResponse(&sentinelv1.StreamPoliciesResponse{
		Sequence: 12,
		Payload: &sentinelv1.StreamPoliciesResponse_PolicyDelta{
			PolicyDelta: &sentinelv1.PolicyDelta{
				Policy: &sentinelv1.PolicySpec{
					PolicyId: "p1", TenantId: "t1", RequestsPerSecond: 99, BurstCapacity: 99, QuotaLimit: 99, QuotaWindowSeconds: 60, Enabled: true, Version: 2,
				},
			},
		},
	}, now)
	if !resStale.StaleIgnored {
		t.Fatal("defect 15 regression: expected StaleIgnored for older sequence 12")
	}

	// Defect 16: Bounded staleness check
	if c.IsStale(now.Add(4*time.Minute), 5*time.Minute) {
		t.Fatal("expected cache to remain fresh within 5m max staleness")
	}
	if !c.IsStale(now.Add(6*time.Minute), 5*time.Minute) {
		t.Fatal("defect 16 regression: expected IsStale=true past 5m max staleness")
	}

	// Revocation works cleanly
	c.ApplyStreamResponse(&sentinelv1.StreamPoliciesResponse{
		Sequence: 16,
		Payload: &sentinelv1.StreamPoliciesResponse_Revocation{
			Revocation: &sentinelv1.RevocationEntry{
				RevocationId: "rev-1",
				TokenJti:     "jti-bad",
				ExpiresAt:    timestamppb.New(now.Add(time.Hour)),
			},
		},
	}, now)
	if !c.IsRevoked("jti-bad", "c1", now) {
		t.Fatal("expected jti-bad to be flagged revoked")
	}
}
