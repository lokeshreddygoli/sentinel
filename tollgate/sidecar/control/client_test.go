package control

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type retryIdemLeaseServer struct {
	sentinelv1.UnimplementedLeaseServiceServer
	sentinelv1.UnimplementedPolicyDistributionServiceServer
	mu          sync.Mutex
	seenAcqKeys []string
	seenRenKeys []string
	acqAttempts int
	renAttempts int
	relReq      *sentinelv1.ReleaseLeaseRequest
}

func (s *retryIdemLeaseServer) AcquireLease(_ context.Context, req *sentinelv1.AcquireLeaseRequest) (*sentinelv1.AcquireLeaseResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acqAttempts++
	s.seenAcqKeys = append(s.seenAcqKeys, req.IdempotencyKey)
	if s.acqAttempts == 1 {
		return nil, status.Error(codes.Unavailable, "transient timeout")
	}
	now := time.Now().UTC()
	return &sentinelv1.AcquireLeaseResponse{
		Granted: true,
		Lease: &sentinelv1.QuotaLease{
			LeaseId:          "lease-retry-1",
			TenantId:         req.TenantId,
			RouteId:          req.RouteId,
			PolicyId:         req.PolicyId,
			PolicyVersion:    req.PolicyVersion,
			GatewayId:        req.GatewayId,
			NodeEpoch:        req.NodeEpoch,
			FencingToken:     1,
			AllocatedAmount:  10,
			StandbyAllowance: 2,
			EnforcementMode:  sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5,
			WindowStart:      timestamppb.New(now.Truncate(time.Minute)),
			WindowEnd:        timestamppb.New(now.Truncate(time.Minute).Add(time.Minute)),
			IssuedAt:         timestamppb.New(now),
			ExpiresAt:        timestamppb.New(now.Add(1 * time.Second)),
			Status:           sentinelv1.LeaseStatus_LEASE_STATUS_ACTIVE,
		},
	}, nil
}

func (s *retryIdemLeaseServer) RenewLease(_ context.Context, req *sentinelv1.RenewLeaseRequest) (*sentinelv1.RenewLeaseResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renAttempts++
	s.seenRenKeys = append(s.seenRenKeys, req.IdempotencyKey)
	if s.renAttempts == 1 {
		return nil, status.Error(codes.Unavailable, "transient renew timeout")
	}
	now := time.Now().UTC()
	return &sentinelv1.RenewLeaseResponse{
		Renewed: true,
		Lease: &sentinelv1.QuotaLease{
			LeaseId:          req.LeaseId,
			PolicyId:         "p1",
			PolicyVersion:    1,
			FencingToken:     1,
			AllocatedAmount:  13,
			StandbyAllowance: 2,
			EnforcementMode:  sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5,
			WindowStart:      timestamppb.New(now.Truncate(time.Minute)),
			WindowEnd:        timestamppb.New(now.Truncate(time.Minute).Add(time.Minute)),
			ExpiresAt:        timestamppb.New(now.Add(30 * time.Second)),
		},
	}, nil
}

func (s *retryIdemLeaseServer) ReleaseLease(_ context.Context, req *sentinelv1.ReleaseLeaseRequest) (*sentinelv1.ReleaseLeaseResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.relReq = req
	return &sentinelv1.ReleaseLeaseResponse{Released: true}, nil
}

// Regression test for Defects 6 & 8:
// Acquire and Renew retries reuse identical idempotency keys, and ReleaseLease accounts for standby + uncertain loans.
func TestStableIdempotencyKeysAcrossRetriesAndReleaseAccounting(t *testing.T) {
	srv := &retryIdemLeaseServer{}
	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	sentinelv1.RegisterLeaseServiceServer(grpcSrv, srv)
	sentinelv1.RegisterPolicyDistributionServiceServer(grpcSrv, srv)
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

	cache := policy.NewCache()
	spec := &sentinelv1.PolicySpec{
		PolicyId: "p1", TenantId: "t1", RouteId: "r1",
		RequestsPerSecond: 100, BurstCapacity: 100, QuotaLimit: 20, QuotaWindowSeconds: 60,
		EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5, Enabled: true, Version: 1,
	}
	cache.ApplySnapshot(&sentinelv1.PolicySnapshot{
		SnapshotSequence: 1,
		Policies:         []*sentinelv1.PolicySpec{spec},
	}, time.Now().UTC())

	eng := tokenbucket.NewEngine()
	client := NewClientFromConn(Config{GatewayID: "gw-1", NodeEpoch: 5, DefaultChunkSize: 10}, conn, cache, eng, nil)
	key := tokenbucket.BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"}

	// Retry 1 fails, retry 2 succeeds -> MUST send identical idempotency_key!
	_ = client.EnsureLeaseSync(context.Background(), key, "r1", spec)
	if err := client.EnsureLeaseSync(context.Background(), key, "r1", spec); err != nil {
		t.Fatalf("acquire retry 2 failed: %v", err)
	}
	srv.mu.Lock()
	if len(srv.seenAcqKeys) != 2 || srv.seenAcqKeys[0] != srv.seenAcqKeys[1] {
		t.Fatalf("defect 6 regression: acquire retries used different idempotency keys: %+v", srv.seenAcqKeys)
	}
	srv.mu.Unlock()

	// Renew retry 1 fails, retry 2 succeeds -> MUST send identical idempotency_key!
	_ = client.EnsureLeaseSync(context.Background(), key, "r1", spec)
	if err := client.EnsureLeaseSync(context.Background(), key, "r1", spec); err != nil {
		t.Fatalf("renew retry 2 failed: %v", err)
	}
	srv.mu.Lock()
	if len(srv.seenRenKeys) != 2 || srv.seenRenKeys[0] != srv.seenRenKeys[1] {
		t.Fatalf("defect 6 regression: renew retries used different idempotency keys: %+v", srv.seenRenKeys)
	}
	srv.mu.Unlock()

	// Reserve a peer loan of 3 tokens, consume 10 regular + 2 standby, then release!
	snap, _ := eng.GetLeaseSnapshot(key)
	_, _, ok := eng.ReserveForLoan(key, "loan-out-1", "gw-2", snap.WindowStart, 1, 3, snap.ExpiresAt)
	if !ok {
		t.Fatal("reserve loan failed")
	}
	for i := 0; i < 10; i++ {
		if !eng.Allow(key, policy.ToRateConfig(spec), 1).Allowed {
			t.Fatalf("regular request %d failed", i)
		}
	}
	eng.SetArbiterDegraded(true)
	for i := 0; i < 2; i++ {
		if !eng.Allow(key, policy.ToRateConfig(spec), 1).Allowed {
			t.Fatalf("standby request %d failed", i)
		}
	}

	client.ReleaseAllActiveLeases(context.Background())
	srv.mu.Lock()
	rel := srv.relReq
	srv.mu.Unlock()
	if rel == nil || rel.RegularConsumed != 10 || rel.StandbyConsumed != 2 || rel.UncertainLoaned != 3 {
		t.Fatalf("defect 8 regression: expected regular=10 standby=2 uncertainLoaned=3 on ReleaseLease, got %+v", rel)
	}
}

func TestDisablePrewarmSkipsColdPoliciesButRenewsHeldLeases(t *testing.T) {
	srv := &retryIdemLeaseServer{acqAttempts: 1, renAttempts: 1}
	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := grpc.NewServer()
	sentinelv1.RegisterLeaseServiceServer(grpcSrv, srv)
	sentinelv1.RegisterPolicyDistributionServiceServer(grpcSrv, srv)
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

	cache := policy.NewCache()
	specCold := &sentinelv1.PolicySpec{
		PolicyId: "p-cold", TenantId: "t1", RouteId: "r-cold",
		RequestsPerSecond: 100, BurstCapacity: 100, QuotaLimit: 20, QuotaWindowSeconds: 60,
		EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT, Enabled: true, Version: 1,
	}
	specHot := &sentinelv1.PolicySpec{
		PolicyId: "p-hot", TenantId: "t1", RouteId: "r-hot",
		RequestsPerSecond: 100, BurstCapacity: 100, QuotaLimit: 20, QuotaWindowSeconds: 60,
		EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT, Enabled: true, Version: 1,
	}
	cache.ApplySnapshot(&sentinelv1.PolicySnapshot{
		SnapshotSequence: 1,
		Policies:         []*sentinelv1.PolicySpec{specCold, specHot},
	}, time.Now().UTC())

	eng := tokenbucket.NewEngine()
	client := NewClientFromConn(Config{
		GatewayID:        "tollgate-sidecar",
		NodeEpoch:        1,
		DefaultChunkSize: 50,
		DisablePrewarm:   true,
	}, conn, cache, eng, nil)

	// Cold sweep with DisablePrewarm=true must acquire 0 leases.
	client.ensureTickerOrStartupLeases(context.Background())
	srv.mu.Lock()
	acqAfterCold := srv.acqAttempts
	srv.mu.Unlock()
	if acqAfterCold != 1 {
		t.Fatalf("expected 0 AcquireLease calls with DisablePrewarm=true on cold policies, got %d", acqAfterCold-1)
	}

	// Simulate an on-demand acquisition for p-hot whose lease is expiring soon;
	// subsequent sweep must renew p-hot without prewarming p-cold.
	hotKey := tokenbucket.BucketKey{TenantID: "t1", PolicyID: "p-hot", RouteID: "r-hot"}
	if err := client.EnsureLeaseSync(context.Background(), hotKey, "r-hot", specHot); err != nil {
		t.Fatalf("on-demand EnsureLeaseSync failed: %v", err)
	}
	client.ensureTickerOrStartupLeases(context.Background())

	srv.mu.Lock()
	acqTotal := srv.acqAttempts - 1
	renTotal := srv.renAttempts - 1
	srv.mu.Unlock()
	if acqTotal != 1 {
		t.Fatalf("expected exactly 1 on-demand AcquireLease call (and none for cold policy), got %d", acqTotal)
	}
	if renTotal != 1 {
		t.Fatalf("expected 1 RenewLease call for expiring held lease, got %d", renTotal)
	}
}
