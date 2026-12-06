package proxy_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/sentinel-platform/sentinel/tollgate/gateway/proxy"
	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/auth"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/control"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/enforcer"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/usage"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type testArbiterServer struct {
	sentinelv1.UnimplementedPolicyDistributionServiceServer
	sentinelv1.UnimplementedLeaseServiceServer
	sentinelv1.UnimplementedUsageIngestionServiceServer

	snapshot      *sentinelv1.PolicySnapshot
	mu            sync.Mutex
	remainingPool int64
	reported      []*sentinelv1.UsageEvent
}

func (s *testArbiterServer) GetPolicySnapshot(_ context.Context, _ *sentinelv1.GetPolicySnapshotRequest) (*sentinelv1.GetPolicySnapshotResponse, error) {
	return &sentinelv1.GetPolicySnapshotResponse{Snapshot: s.snapshot}, nil
}

func (s *testArbiterServer) StreamPolicies(req *sentinelv1.StreamPoliciesRequest, stream grpc.ServerStreamingServer[sentinelv1.StreamPoliciesResponse]) error {
	<-stream.Context().Done()
	return nil
}

func (s *testArbiterServer) AckPolicyEvent(_ context.Context, _ *sentinelv1.AckPolicyEventRequest) (*sentinelv1.AckPolicyEventResponse, error) {
	return &sentinelv1.AckPolicyEventResponse{Recorded: true}, nil
}

func (s *testArbiterServer) RegisterGateway(_ context.Context, _ *sentinelv1.RegisterGatewayRequest) (*sentinelv1.RegisterGatewayResponse, error) {
	return &sentinelv1.RegisterGatewayResponse{Registered: true, ServerTime: timestamppb.Now()}, nil
}

func (s *testArbiterServer) AcquireLease(_ context.Context, req *sentinelv1.AcquireLeaseRequest) (*sentinelv1.AcquireLeaseResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.remainingPool <= 0 {
		return &sentinelv1.AcquireLeaseResponse{Granted: false, Exhausted: true, RetryAfterMs: 2000, RejectionReason: "QUOTA_EXHAUSTED"}, nil
	}
	grant := req.RequestedAmount
	if grant <= 0 || grant > s.remainingPool {
		grant = s.remainingPool
	}
	s.remainingPool -= grant
	now := time.Now().UTC()
	return &sentinelv1.AcquireLeaseResponse{
		Granted:             true,
		WindowRemainingPool: s.remainingPool,
		Lease: &sentinelv1.QuotaLease{
			LeaseId:         "lease-1",
			TenantId:        req.TenantId,
			RouteId:         req.RouteId,
			PolicyId:        req.PolicyId,
			PolicyVersion:   req.PolicyVersion,
			GatewayId:       req.GatewayId,
			NodeEpoch:       req.NodeEpoch,
			FencingToken:    1,
			AllocatedAmount: grant,
			EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT,
			WindowStart:     timestamppb.New(now.Truncate(time.Minute)),
			WindowEnd:       timestamppb.New(now.Truncate(time.Minute).Add(time.Minute)),
			IssuedAt:        timestamppb.New(now),
			ExpiresAt:       timestamppb.New(now.Add(30 * time.Second)),
			Status:          sentinelv1.LeaseStatus_LEASE_STATUS_ACTIVE,
		},
	}, nil
}

func (s *testArbiterServer) RenewLease(_ context.Context, _ *sentinelv1.RenewLeaseRequest) (*sentinelv1.RenewLeaseResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &sentinelv1.RenewLeaseResponse{Renewed: false, Exhausted: true, RetryAfterMs: 2000, RejectionReason: "QUOTA_EXHAUSTED"}, nil
}

func (s *testArbiterServer) ReleaseLease(_ context.Context, _ *sentinelv1.ReleaseLeaseRequest) (*sentinelv1.ReleaseLeaseResponse, error) {
	return &sentinelv1.ReleaseLeaseResponse{Released: true}, nil
}

func (s *testArbiterServer) ReportUsageBatch(_ context.Context, req *sentinelv1.ReportUsageBatchRequest) (*sentinelv1.ReportUsageBatchResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reported = append(s.reported, req.Events...)
	acked := make([]string, 0, len(req.Events))
	for _, ev := range req.Events {
		acked = append(acked, ev.EventId)
	}
	return &sentinelv1.ReportUsageBatchResponse{
		AcceptedCount: int32(len(req.Events)),
		AckedEventIds: acked,
	}, nil
}

func TestVerticalSliceGatewayEndToEndEnforcementAndUsageReporting(t *testing.T) {
	// 1. Upstream API
	var upstreamHits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"tenant":"` + r.Header.Get("X-Sentinel-Tenant-Id") + `"}`))
	}))
	defer upstream.Close()

	// 2. RSA keypair & JWKS endpoint
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	kid := "k1"
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{{
				"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256",
				"n": base64.RawURLEncoding.EncodeToString(priv.N.Bytes()),
				"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.E)).Bytes()),
			}},
		})
	}))
	defer jwksSrv.Close()

	// 3. In-memory gRPC Arbiter server with strict quota = 3
	arbiterSrv := &testArbiterServer{
		remainingPool: 3,
		snapshot: &sentinelv1.PolicySnapshot{
			SnapshotSequence: 1,
			Tenants: []*sentinelv1.TenantSummary{
				{TenantId: "tenant-1", Name: "acme", Status: sentinelv1.TenantStatus_TENANT_STATUS_ACTIVE, Version: 1},
			},
			Routes: []*sentinelv1.RouteSpec{
				{RouteId: "route-1", TenantId: "tenant-1", Method: "GET", PathPattern: "/api/v1/orders/*", UpstreamUrl: upstream.URL, Priority: 10, Enabled: true, Version: 1},
			},
			Policies: []*sentinelv1.PolicySpec{
				{PolicyId: "pol-1", TenantId: "tenant-1", RouteId: "route-1", RequestsPerSecond: 100, BurstCapacity: 10, QuotaLimit: 3, QuotaWindowSeconds: 60, EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT, RequestCost: 1, Priority: 10, Enabled: true, Version: 1},
			},
		},
	}

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	sentinelv1.RegisterPolicyDistributionServiceServer(grpcSrv, arbiterSrv)
	sentinelv1.RegisterLeaseServiceServer(grpcSrv, arbiterSrv)
	sentinelv1.RegisterUsageIngestionServiceServer(grpcSrv, arbiterSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 4. Wire Tollgate components
	cache := policy.NewCache()
	engine := tokenbucket.NewEngine()
	verifier := auth.NewVerifier(jwksSrv.URL, "https://arbiter.sentinel.local", "sentinel-api", jwksSrv.Client())
	if err := verifier.RefreshJWKS(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctrl := control.NewClientFromConn(control.Config{
		GatewayID:        "tollgate-test-1",
		NodeEpoch:        100,
		DefaultChunkSize: 10,
	}, conn, cache, engine, nil)

	spool, err := usage.NewSpool(t.TempDir(), "tollgate-test-1", 100, 1024*1024, true)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	reporter := usage.NewReporter(spool, ctrl, "tollgate-test-1", 100, 10, 100*time.Millisecond)

	if err := ctrl.RegisterGateway(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.SyncInitialSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Warm lease synchronously in setup before requests
	if err := ctrl.EnsureLeaseSync(context.Background(), tokenbucket.BucketKey{
		TenantID: "tenant-1", PolicyID: "pol-1", RouteID: "route-1",
	}, "route-1", arbiterSrv.snapshot.Policies[0]); err != nil {
		t.Fatal(err)
	}

	enf := enforcer.NewEnforcer(verifier, cache, engine, ctrl, reporter, tokenbucket.RealClock{})
	gwSrv := proxy.NewServer(enf, cache, proxy.Config{
		TrustedUpstreamHosts: []string{"127.0.0.1", "localhost"},
	}, nil)
	edge := httptest.NewServer(gwSrv.Handler())
	defer edge.Close()

	// 5. Mint valid JWT
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":       "https://arbiter.sentinel.local",
		"aud":       []string{"sentinel-api"},
		"jti":       "jti-1",
		"tenant_id": "tenant-1",
		"client_id": "sc_test",
		"exp":       time.Now().Add(5 * time.Minute).Unix(),
	})
	tok.Header["kid"] = kid
	jwtStr, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}

	// Unauthenticated request -> 401
	unauthResp, err := http.Get(edge.URL + "/api/v1/orders/1")
	if err != nil {
		t.Fatal(err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated request, got %d", unauthResp.StatusCode)
	}

	// 3 allowed requests -> 200 OK reaching upstream
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodGet, edge.URL+"/api/v1/orders/1", nil)
		req.Header.Set("Authorization", "Bearer "+jwtStr)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on allowed request %d, got %d", i, resp.StatusCode)
		}
	}

	// 4th & 5th requests -> 429 Too Many Requests
	for i := 0; i < 2; i++ {
		req, _ := http.NewRequest(http.MethodGet, edge.URL+"/api/v1/orders/1", nil)
		req.Header.Set("Authorization", "Bearer "+jwtStr)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("expected 429 on exhausted request %d, got %d", i, resp.StatusCode)
		}
		if resp.Header.Get("Retry-After") == "" {
			t.Fatal("expected Retry-After header on 429")
		}
	}

	if upstreamHits.Load() != 3 {
		t.Fatalf("strict quota invariant failed: expected exactly 3 upstream hits, got %d", upstreamHits.Load())
	}

	// Flush usage spool to Arbiter gRPC server and verify recorded usage events
	if err := reporter.FlushOnce(context.Background()); err != nil {
		t.Fatalf("usage flush failed: %v", err)
	}
	arbiterSrv.mu.Lock()
	reported := len(arbiterSrv.reported)
	arbiterSrv.mu.Unlock()
	if reported != 5 {
		t.Fatalf("expected 5 reported usage events (3 allowed + 2 denied), got %d", reported)
	}

	// /readyz must fail closed (503) when spool storage is unhealthy
	unhealthySrv := proxy.NewServer(enf, cache, proxy.Config{
		TrustedUpstreamHosts: []string{"127.0.0.1", "localhost"},
		SpoolHealthyFn:       func() bool { return false },
	}, nil)
	unhealthyEdge := httptest.NewServer(unhealthySrv.Handler())
	defer unhealthyEdge.Close()
	rResp, err := http.Get(unhealthyEdge.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	rResp.Body.Close()
	if rResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 /readyz when spool unhealthy, got %d", rResp.StatusCode)
	}
}
