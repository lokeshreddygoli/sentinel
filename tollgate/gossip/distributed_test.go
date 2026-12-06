package gossip_test

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/gossip"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// simulatedArbiterLedger enforces the exact PostgreSQL conservation equation across 3 gateways,
// supporting outages, restarts/fencing, and strict/bounded overshoot limits.
type simulatedArbiterLedger struct {
	sentinelv1.UnimplementedPolicyDistributionServiceServer
	sentinelv1.UnimplementedLeaseServiceServer

	mu               sync.Mutex
	down             bool
	quotaLimit       int64
	mode             sentinelv1.EnforcementMode
	policyVersion    int64
	authorizedBudget int64
	availablePool    int64
	activeLeased     int64
	settledConsumed  int64
	uncertainExpired int64
	fencingCounter   int64
	epochs           map[string]int64
	leases           map[string]*sentinelv1.QuotaLease
	leasesConsumed   map[string]int64
	acqIdem          map[string]*sentinelv1.AcquireLeaseResponse
	winStart         time.Time
	winEnd           time.Time
}

func newSimArbiter(quota int64, mode sentinelv1.EnforcementMode) *simulatedArbiterLedger {
	now := time.Now().UTC().Truncate(time.Minute)
	budget := quota
	if mode == sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5 {
		budget = quota + (quota*5)/100
	} else if mode == sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_20 {
		budget = quota + (quota*20)/100
	}
	return &simulatedArbiterLedger{
		quotaLimit:       quota,
		mode:             mode,
		policyVersion:    1,
		authorizedBudget: budget,
		availablePool:    budget,
		epochs:           make(map[string]int64),
		leases:           make(map[string]*sentinelv1.QuotaLease),
		leasesConsumed:   make(map[string]int64),
		acqIdem:          make(map[string]*sentinelv1.AcquireLeaseResponse),
		winStart:         now,
		winEnd:           now.Add(2 * time.Minute),
	}
}

func (a *simulatedArbiterLedger) SetDown(d bool) {
	a.mu.Lock()
	a.down = d
	a.mu.Unlock()
}

func (a *simulatedArbiterLedger) UpdatePolicy(version, quota int64, mode sentinelv1.EnforcementMode) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.policyVersion = version
	a.quotaLimit = quota
	a.mode = mode
	budget := quota
	if mode == sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5 {
		budget = quota + (quota*5)/100
	} else if mode == sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_20 {
		budget = quota + (quota*20)/100
	}
	a.authorizedBudget = budget
	usedOrHeld := a.activeLeased + a.settledConsumed + a.uncertainExpired
	rem := budget - usedOrHeld
	if rem < 0 {
		rem = 0
	}
	a.availablePool = rem
	for _, l := range a.leases {
		if l.Status == sentinelv1.LeaseStatus_LEASE_STATUS_ACTIVE {
			l.PolicyVersion = version
			l.EnforcementMode = mode
		}
	}
}

func (a *simulatedArbiterLedger) RegisterGateway(_ context.Context, req *sentinelv1.RegisterGatewayRequest) (*sentinelv1.RegisterGatewayResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.down {
		return nil, status.Error(codes.Unavailable, "arbiter down")
	}
	prev := a.epochs[req.GatewayId]
	if req.NodeEpoch < prev {
		return nil, status.Error(codes.InvalidArgument, "stale epoch")
	}
	var fenced int64
	if req.NodeEpoch > prev {
		for id, l := range a.leases {
			if l.GatewayId == req.GatewayId && l.NodeEpoch < req.NodeEpoch && l.Status == sentinelv1.LeaseStatus_LEASE_STATUS_ACTIVE {
				held := l.AllocatedAmount + l.StandbyAllowance
				confirmed := a.leasesConsumed[id]
				unc := held - confirmed
				a.activeLeased -= held
				a.settledConsumed += confirmed
				a.uncertainExpired += unc
				l.Status = sentinelv1.LeaseStatus_LEASE_STATUS_FENCED
				fenced++
			}
		}
	}
	a.epochs[req.GatewayId] = req.NodeEpoch
	return &sentinelv1.RegisterGatewayResponse{Registered: true, FencedPriorLeases: fenced, ServerTime: timestamppb.Now()}, nil
}

func (a *simulatedArbiterLedger) AcquireLease(_ context.Context, req *sentinelv1.AcquireLeaseRequest) (*sentinelv1.AcquireLeaseResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.down {
		return nil, status.Error(codes.Unavailable, "arbiter down")
	}
	k := fmt.Sprintf("%s:%d:%s", req.GatewayId, req.NodeEpoch, req.IdempotencyKey)
	if prev, ok := a.acqIdem[k]; ok {
		return prev, nil
	}
	if a.availablePool <= 0 {
		return &sentinelv1.AcquireLeaseResponse{Granted: false, Exhausted: true, RetryAfterMs: 250}, nil
	}
	grant := req.RequestedAmount
	if grant <= 0 || grant > a.availablePool {
		grant = a.availablePool
	}
	a.availablePool -= grant
	var standby int64
	if a.mode != sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT && a.availablePool > 0 {
		overshoot := a.authorizedBudget - a.quotaLimit
		standby = overshoot / 3
		if standby > a.availablePool {
			standby = a.availablePool
		}
		a.availablePool -= standby
	}
	a.activeLeased += grant + standby
	a.fencingCounter++
	id := fmt.Sprintf("lease-%d", a.fencingCounter)
	lease := &sentinelv1.QuotaLease{
		LeaseId:          id,
		TenantId:         req.TenantId,
		RouteId:          req.RouteId,
		PolicyId:         req.PolicyId,
		PolicyVersion:    a.policyVersion,
		GatewayId:        req.GatewayId,
		NodeEpoch:        req.NodeEpoch,
		FencingToken:     a.fencingCounter,
		AllocatedAmount:  grant,
		StandbyAllowance: standby,
		EnforcementMode:  a.mode,
		WindowStart:      timestamppb.New(a.winStart),
		WindowEnd:        timestamppb.New(a.winEnd),
		IssuedAt:         timestamppb.Now(),
		ExpiresAt:        timestamppb.New(time.Now().UTC().Add(30 * time.Second)),
		Status:           sentinelv1.LeaseStatus_LEASE_STATUS_ACTIVE,
	}
	a.leases[id] = lease
	resp := &sentinelv1.AcquireLeaseResponse{Granted: true, Lease: lease, WindowRemainingPool: a.availablePool, CurrentPolicyVersion: a.policyVersion}
	a.acqIdem[k] = resp
	return resp, nil
}

func (a *simulatedArbiterLedger) RenewLease(_ context.Context, req *sentinelv1.RenewLeaseRequest) (*sentinelv1.RenewLeaseResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.down {
		return nil, status.Error(codes.Unavailable, "arbiter down")
	}
	l, ok := a.leases[req.LeaseId]
	if !ok || l.Status != sentinelv1.LeaseStatus_LEASE_STATUS_ACTIVE || l.NodeEpoch != req.NodeEpoch {
		return &sentinelv1.RenewLeaseResponse{Renewed: false, Fenced: true}, nil
	}
	reported := req.RegularConsumed + req.StandbyConsumed
	if reported > a.leasesConsumed[req.LeaseId] {
		a.leasesConsumed[req.LeaseId] = reported
	}
	extra := req.AdditionalRequested
	if extra > a.availablePool {
		extra = a.availablePool
	}
	a.availablePool -= extra
	a.activeLeased += extra
	l.AllocatedAmount += extra
	l.ExpiresAt = timestamppb.New(time.Now().UTC().Add(30 * time.Second))
	return &sentinelv1.RenewLeaseResponse{
		Renewed:              true,
		Exhausted:            a.availablePool == 0 && extra < req.AdditionalRequested,
		Lease:                l,
		CurrentPolicyVersion: a.policyVersion,
	}, nil
}

func TestThreeNodeSWIMDiscoveryFailureDetectionAndPeerSecurity(t *testing.T) {
	secret := "cluster-shared-swim-and-rpc-secret"

	e1 := tokenbucket.NewEngine()
	m1, err := gossip.Start(gossip.Config{
		GatewayID:            "gw-1",
		NodeEpoch:            1,
		GossipBindAddr:       "127.0.0.1",
		GossipBindPort:       0,
		GossipAdvertiseAddr:  "127.0.0.1",
		GossipSecret:         secret,
		PeerRPCListenAddr:    "127.0.0.1:0",
		AllowInsecureDevAuth: true,
		SharedSecret:         secret,
	}, e1)
	if err != nil {
		t.Fatal(err)
	}
	defer m1.Shutdown(context.Background())

	seedAddr := fmt.Sprintf("127.0.0.1:%d", m1.Membership.LocalPort())

	e2 := tokenbucket.NewEngine()
	m2, err := gossip.Start(gossip.Config{
		GatewayID:            "gw-2",
		NodeEpoch:            1,
		GossipBindAddr:       "127.0.0.1",
		GossipBindPort:       0,
		GossipAdvertiseAddr:  "127.0.0.1",
		GossipSeeds:          []string{seedAddr},
		GossipSecret:         secret,
		PeerRPCListenAddr:    "127.0.0.1:0",
		AllowInsecureDevAuth: true,
		SharedSecret:         secret,
	}, e2)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Shutdown(context.Background())

	e3 := tokenbucket.NewEngine()
	m3, err := gossip.Start(gossip.Config{
		GatewayID:            "gw-3",
		NodeEpoch:            1,
		GossipBindAddr:       "127.0.0.1",
		GossipBindPort:       0,
		GossipAdvertiseAddr:  "127.0.0.1",
		GossipSeeds:          []string{seedAddr},
		GossipSecret:         secret,
		PeerRPCListenAddr:    "127.0.0.1:0",
		AllowInsecureDevAuth: true,
		SharedSecret:         secret,
	}, e3)
	if err != nil {
		t.Fatal(err)
	}

	// Wait for 3-node SWIM convergence
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if m1.Membership.MemberCount() == 3 && len(m1.Membership.AlivePeers()) == 2 && len(m2.Membership.AlivePeers()) == 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if m1.Membership.MemberCount() != 3 || len(m1.Membership.AlivePeers()) != 2 {
		t.Fatalf("expected 3 SWIM members and 2 peers on gw-1, got members=%d peers=%d", m1.Membership.MemberCount(), len(m1.Membership.AlivePeers()))
	}

	// Verify forged/unauthenticated peer RPC is rejected!
	peers := m1.Membership.AlivePeers()
	badConn, err := grpc.NewClient(peers[0].PeerRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer badConn.Close()
	badClient := sentinelv1.NewPeerLoanServiceClient(badConn)
	_, badErr := badClient.RequestLoan(context.Background(), &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "spoofed", BorrowerEpoch: 1, RequestedAmount: 1, IdempotencyKey: "k",
	})
	if status.Code(badErr) != codes.Unauthenticated {
		t.Fatalf("expected UNAUTHENTICATED on unauthenticated peer loan RPC, got %v", badErr)
	}

	// Spoofed borrower_node_id with valid secret must also be rejected!
	spoofCtx := metadata.AppendToOutgoingContext(context.Background(), gossip.PeerIDHeader, "gw-1", gossip.PeerSecretHeader, secret)
	_, spoofErr := badClient.RequestLoan(spoofCtx, &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "gw-999", BorrowerEpoch: 1, RequestedAmount: 1, IdempotencyKey: "k",
	})
	if status.Code(spoofErr) != codes.PermissionDenied {
		t.Fatalf("expected PERMISSION_DENIED on spoofed borrower_node_id, got %v", spoofErr)
	}

	// Leave gw-3 -> gw-1 detects departure cleanly
	m3.Shutdown(context.Background())
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(m1.Membership.AlivePeers()) == 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(m1.Membership.AlivePeers()) != 1 {
		t.Fatalf("expected gw-1 to converge to 1 alive peer after gw-3 left, got %d", len(m1.Membership.AlivePeers()))
	}
}

func TestThreeGatewaysStrictAndBoundedConservationWithBorrowingOutageAndRestart(t *testing.T) {
	cases := []struct {
		name      string
		quota     int64
		mode      sentinelv1.EnforcementMode
		maxBudget int64
	}{
		{"STRICT", 60, sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT, 60},
		{"BOUNDED_5", 60, sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5, 63},
		{"BOUNDED_20", 60, sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_20, 72},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			arbiter := newSimArbiter(tc.quota, tc.mode)
			key := tokenbucket.BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"}
			spec := &sentinelv1.PolicySpec{
				PolicyId: "p1", TenantId: "t1", RouteId: "r1",
				RequestsPerSecond: 100000, BurstCapacity: 1000, QuotaLimit: tc.quota,
				QuotaWindowSeconds: 120, EnforcementMode: tc.mode, RequestCost: 1, Enabled: true, Version: 1,
			}
			cfg := policy.ToRateConfig(spec)

			// Start 3 independent Tollgate nodes in a SWIM mesh
			type node struct {
				id     string
				epoch  atomic.Int64
				engine *tokenbucket.Engine
				mgr    *gossip.Manager
			}
			nodes := make([]*node, 3)
			var seed string
			secret := "dist-test-secret"
			for i := 0; i < 3; i++ {
				eng := tokenbucket.NewEngine()
				var seeds []string
				if seed != "" {
					seeds = []string{seed}
				}
				mgr, err := gossip.Start(gossip.Config{
					GatewayID:            fmt.Sprintf("gw-%d", i+1),
					NodeEpoch:            1,
					GossipBindAddr:       "127.0.0.1",
					GossipBindPort:       0,
					GossipAdvertiseAddr:  "127.0.0.1",
					GossipSeeds:          seeds,
					GossipSecret:         secret,
					PeerRPCListenAddr:    "127.0.0.1:0",
					LoanTTL:              400 * time.Millisecond,
					ExpiryGrace:          100 * time.Millisecond,
					DefaultBorrowAmount:  5,
					AllowInsecureDevAuth: true,
					SharedSecret:         secret,
				}, eng)
				if err != nil {
					t.Fatal(err)
				}
				defer mgr.Shutdown(context.Background())
				if i == 0 {
					seed = fmt.Sprintf("127.0.0.1:%d", mgr.Membership.LocalPort())
				}
				mgr.Run(ctx)
				nodes[i] = &node{id: fmt.Sprintf("gw-%d", i+1), engine: eng, mgr: mgr}
				nodes[i].epoch.Store(1)
			}

			// Wait for mesh discovery
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if len(nodes[0].mgr.Membership.AlivePeers()) == 2 && len(nodes[1].mgr.Membership.AlivePeers()) == 2 {
					break
				}
				time.Sleep(30 * time.Millisecond)
			}

			// Allocate uneven initial leases from Arbiter: gw-1 gets 30, gw-2 gets 10, gw-3 gets 0 initially
			_, _ = arbiter.RegisterGateway(ctx, &sentinelv1.RegisterGatewayRequest{GatewayId: "gw-1", NodeEpoch: 1})
			_, _ = arbiter.RegisterGateway(ctx, &sentinelv1.RegisterGatewayRequest{GatewayId: "gw-2", NodeEpoch: 1})
			_, _ = arbiter.RegisterGateway(ctx, &sentinelv1.RegisterGatewayRequest{GatewayId: "gw-3", NodeEpoch: 1})

			acq := func(n *node, reqAmt int64, idem string) {
				resp, err := arbiter.AcquireLease(ctx, &sentinelv1.AcquireLeaseRequest{
					GatewayId: n.id, NodeEpoch: n.epoch.Load(), TenantId: "t1", RouteId: "r1", PolicyId: "p1",
					PolicyVersion: 1, RequestedAmount: reqAmt, IdempotencyKey: idem,
				})
				if err == nil && resp.Granted {
					l := resp.Lease
					n.engine.UpsertLease(key, cfg, tokenbucket.LeaseState{
						LeaseID: l.LeaseId, PolicyID: l.PolicyId, PolicyVersion: l.PolicyVersion, FencingToken: l.FencingToken,
						WindowStart: l.WindowStart.AsTime(), WindowEnd: l.WindowEnd.AsTime(), ExpiresAt: l.ExpiresAt.AsTime(),
						Allocated: l.AllocatedAmount, StandbyAllocated: l.StandbyAllowance, EnforcementMode: cfg.EnforcementMode,
					})
				}
			}

			acq(nodes[0], 30, "init-1")
			acq(nodes[1], 10, "init-2")

			var totalAllowed atomic.Int64
			var wg sync.WaitGroup

			// Simulate concurrent traffic across all 3 gateways while:
			// - gw-3 borrows from gw-1/gw-2
			// - Arbiter goes down mid-way (forcing standby/peer loans without exceeding budget!)
			// - gw-2 restarts with epoch=2 (fencing prior lease conservatively)
			for idx, n := range nodes {
				wg.Add(1)
				go func(nodeIdx int, nd *node) {
					defer wg.Done()
					rng := rand.New(rand.NewSource(int64(nodeIdx + 42)))
					for step := 0; step < 80; step++ {
						d := nd.engine.Allow(key, cfg, 1)
						if d.Allowed {
							totalAllowed.Add(1)
						} else if d.DenyReason == tokenbucket.DenyQuotaExhausted {
							// Try peer borrowing or Arbiter acquisition
							if !nd.mgr.Loans.TryBorrow(ctx, key, spec) {
								acq(nd, 10, fmt.Sprintf("step-%d-%d", nodeIdx, step))
							}
						}
						if step%25 == 0 {
							nd.mgr.Loans.ReconcileOnce(ctx)
						}
						time.Sleep(time.Duration(rng.Intn(3)+1) * time.Millisecond)
					}
				}(idx, n)
			}

			// Inject Arbiter outage mid-flight, then restore, then simulate gw-2 restart at epoch=2!
			time.Sleep(20 * time.Millisecond)
			arbiter.SetDown(true)
			for _, n := range nodes {
				n.engine.SetArbiterDegraded(true)
			}
			time.Sleep(25 * time.Millisecond)
			arbiter.SetDown(false)
			for _, n := range nodes {
				n.engine.SetArbiterDegraded(false)
			}
			// Simulate gw-2 restarting with nodeEpoch=2 -> fences prior gw-2 lease cleanly without budget leak.
			nodes[1].epoch.Store(2)
			_, _ = arbiter.RegisterGateway(ctx, &sentinelv1.RegisterGatewayRequest{GatewayId: nodes[1].id, NodeEpoch: 2})

			wg.Wait()

			spent := totalAllowed.Load()
			if spent > tc.maxBudget {
				t.Fatalf("%s invariant violated: totalAllowed=%d > maxBudget=%d", tc.name, spent, tc.maxBudget)
			}
			if spent == 0 {
				t.Fatalf("expected non-zero allowed requests in %s test", tc.name)
			}
			t.Logf("%s verified: totalAllowed=%d <= maxBudget=%d (quota=%d)", tc.name, spent, tc.maxBudget, tc.quota)
		})
	}
}

func TestLostLoanReturnNeverAutoReclaimsOnExpiry(t *testing.T) {
	engLender := tokenbucket.NewEngine()
	now := time.Now().UTC()
	key := tokenbucket.BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"}
	cfg := tokenbucket.RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1,
		EnforcementMode: tokenbucket.ModeStrict, QuotaLimit: 10, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true,
	}
	engLender.UpsertLease(key, cfg, tokenbucket.LeaseState{
		LeaseID: "l-1", PolicyID: "p1", PolicyVersion: 1, FencingToken: 1,
		WindowStart: now, WindowEnd: now.Add(time.Minute), ExpiresAt: now.Add(30 * time.Second),
		Allocated: 10, EnforcementMode: tokenbucket.ModeStrict,
	})

	lm := gossip.NewLoanManager(gossip.PeerLoanConfig{
		GatewayID: "lender", NodeEpoch: 1, LoanTTL: 100 * time.Millisecond, ExpiryGrace: 50 * time.Millisecond,
		AllowInsecureDevAuth: true, SharedSecret: "s",
	}, engLender, nil, nil)

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(gossip.PeerIDHeader, "borrower", gossip.PeerSecretHeader, "s"))
	grantResp, err := lm.RequestLoan(ctx, &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "borrower", BorrowerEpoch: 1, TenantId: "t1", RouteId: "r1", PolicyId: "p1",
		PolicyVersion: 1, WindowStart: timestamppb.New(now), WindowEnd: timestamppb.New(now.Add(time.Minute)),
		RequestedAmount: 5, IdempotencyKey: "loan-lost-1", LoanId: "loan-lost-id",
	})
	if err != nil || !grantResp.Granted {
		t.Fatalf("expected initial loan grant, got err=%v resp=%+v", err, grantResp)
	}
	granted := grantResp.Loan.GrantedAmount

	// Wait past LoanTTL + ExpiryGrace without borrower ever calling ReturnLoan (partition / crash)
	time.Sleep(200 * time.Millisecond)
	lm.ReconcileOnce(context.Background())

	// Late ReturnLoan arriving AFTER lender retired loan as EXPIRED_UNCERTAIN must be rejected!
	lateRet, err := lm.ReturnLoan(ctx, &sentinelv1.ReturnLoanRequest{
		LoanId: "loan-lost-id", BorrowerNodeId: "borrower", BorrowerEpoch: 1,
		ConsumedAmount: 0, UnusedAmount: granted, IdempotencyKey: "ret-late",
	})
	if err != nil || lateRet.Reconciled || lateRet.LoanState != string(tokenbucket.LoanStateExpiredUncertain) {
		t.Fatalf("expected late return on expired uncertain loan to be rejected, got err=%v resp=%+v", err, lateRet)
	}

	// Lender must only be able to spend (10 - granted), NEVER reclaiming the lost loan!
	lenderAllowed := int64(0)
	for i := 0; i < 15; i++ {
		if engLender.Allow(key, cfg, 1).Allowed {
			lenderAllowed++
		}
	}
	if lenderAllowed != 10-granted {
		t.Fatalf("double-spend violation: lender allowed=%d, expected %d", lenderAllowed, 10-granted)
	}
}

func TestThreeGatewaysChangingPolicyVersionAndQuotaCap(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start with v1: BOUNDED_20 quota=60 -> total authorized budget 72.
	arbiter := newSimArbiter(60, sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_20)
	key := tokenbucket.BucketKey{TenantID: "t1", PolicyID: "p-ver", RouteID: "r1"}
	specV1 := &sentinelv1.PolicySpec{
		PolicyId: "p-ver", TenantId: "t1", RouteId: "r1",
		RequestsPerSecond: 100000, BurstCapacity: 1000, QuotaLimit: 60,
		QuotaWindowSeconds: 120, EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_20,
		RequestCost: 1, Enabled: true, Version: 1,
	}
	cfgV1 := policy.ToRateConfig(specV1)

	engines := make([]*tokenbucket.Engine, 3)
	mgrs := make([]*gossip.Manager, 3)
	var seed string
	secret := "policy-ver-secret"
	for i := 0; i < 3; i++ {
		engines[i] = tokenbucket.NewEngine()
		var seeds []string
		if seed != "" {
			seeds = []string{seed}
		}
		mgr, err := gossip.Start(gossip.Config{
			GatewayID:            fmt.Sprintf("gw-%d", i+1),
			NodeEpoch:            1,
			GossipBindAddr:       "127.0.0.1",
			GossipBindPort:       0,
			GossipAdvertiseAddr:  "127.0.0.1",
			GossipSeeds:          seeds,
			GossipSecret:         secret,
			PeerRPCListenAddr:    "127.0.0.1:0",
			LoanTTL:              400 * time.Millisecond,
			ExpiryGrace:          100 * time.Millisecond,
			DefaultBorrowAmount:  5,
			AllowInsecureDevAuth: true,
			SharedSecret:         secret,
		}, engines[i])
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Shutdown(context.Background())
		if i == 0 {
			seed = fmt.Sprintf("127.0.0.1:%d", mgr.Membership.LocalPort())
		}
		mgr.Run(ctx)
		mgrs[i] = mgr
		_, _ = arbiter.RegisterGateway(ctx, &sentinelv1.RegisterGatewayRequest{GatewayId: fmt.Sprintf("gw-%d", i+1), NodeEpoch: 1})
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(mgrs[0].Membership.AlivePeers()) == 2 && len(mgrs[2].Membership.AlivePeers()) == 2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// gw-1 gets 15 (+standby), gw-2 gets 10 (+standby), gw-3 gets 0
	for i, amt := range []int64{15, 10} {
		resp, err := arbiter.AcquireLease(ctx, &sentinelv1.AcquireLeaseRequest{
			GatewayId: fmt.Sprintf("gw-%d", i+1), NodeEpoch: 1, TenantId: "t1", RouteId: "r1", PolicyId: "p-ver",
			PolicyVersion: 1, RequestedAmount: amt, IdempotencyKey: fmt.Sprintf("v1-init-%d", i),
		})
		if err != nil || !resp.Granted {
			t.Fatalf("acquire v1 failed: err=%v resp=%+v", err, resp)
		}
		l := resp.Lease
		engines[i].UpsertLease(key, cfgV1, tokenbucket.LeaseState{
			LeaseID: l.LeaseId, PolicyID: l.PolicyId, PolicyVersion: l.PolicyVersion, FencingToken: l.FencingToken,
			WindowStart: l.WindowStart.AsTime(), WindowEnd: l.WindowEnd.AsTime(), ExpiresAt: l.ExpiresAt.AsTime(),
			Allocated: l.AllocatedAmount, StandbyAllocated: l.StandbyAllowance, EnforcementMode: cfgV1.EnforcementMode,
		})
	}

	// Phase 1 (v1): consume 20 requests across gw-1 and gw-3 (gw-3 borrows from gw-1).
	var phase1Allowed int64
	for i := 0; i < 12; i++ {
		if engines[0].Allow(key, cfgV1, 1).Allowed {
			phase1Allowed++
		}
	}
	if !mgrs[2].Loans.TryBorrow(ctx, key, specV1) {
		// Even if standby/lease is empty on gw-1, verify behavior when gw-2 lends to gw-3
		if !mgrs[2].Loans.TryBorrow(ctx, key, specV1) {
			t.Log("gw-3 borrow deferred until next peer with spare")
		}
	}
	for i := 0; i < 8; i++ {
		if engines[2].Allow(key, cfgV1, 1).Allowed {
			phase1Allowed++
		}
	}

	// Admin upgrades policy to v2: STRICT mode and tighter quota cap of 30 (only 5 headroom remains above 25 leased/used, and STRICT removes standby).
	specV2 := &sentinelv1.PolicySpec{
		PolicyId: "p-ver", TenantId: "t1", RouteId: "r1",
		RequestsPerSecond: 100000, BurstCapacity: 1000, QuotaLimit: 30,
		QuotaWindowSeconds: 120, EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT,
		RequestCost: 1, Enabled: true, Version: 2,
	}
	cfgV2 := policy.ToRateConfig(specV2)
	arbiter.UpdatePolicy(2, 30, sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT)
	for i, eng := range engines {
		eng.ApplyPolicy(key, cfgV2)
		// Mirrors Tollgate's NeedRenewal workflow when PolicyVersion increases: renew active lease to v2.
		if snap, ok := eng.GetLeaseSnapshot(key); ok {
			renResp, err := arbiter.RenewLease(ctx, &sentinelv1.RenewLeaseRequest{
				GatewayId: fmt.Sprintf("gw-%d", i+1), NodeEpoch: 1, LeaseId: snap.LeaseID,
				FencingToken: snap.FencingToken, RegularConsumed: snap.Consumed, StandbyConsumed: snap.StandbyConsumed,
				AdditionalRequested: 0, IdempotencyKey: fmt.Sprintf("v2-sync-%d", i),
			})
			if err == nil && renResp.Renewed && renResp.Lease != nil {
				l := renResp.Lease
				eng.UpsertLease(key, cfgV2, tokenbucket.LeaseState{
					LeaseID: l.LeaseId, PolicyID: l.PolicyId, PolicyVersion: l.PolicyVersion, FencingToken: l.FencingToken,
					WindowStart: l.WindowStart.AsTime(), WindowEnd: l.WindowEnd.AsTime(), ExpiresAt: l.ExpiresAt.AsTime(),
					Allocated: l.AllocatedAmount, StandbyAllocated: l.StandbyAllowance, EnforcementMode: cfgV2.EnforcementMode,
				})
			}
		}
	}

	// Verify stale v1 borrow request sent to gw-2 (already at v2) is rejected with POLICY_VERSION_MISMATCH.
	snap2, ok := engines[1].GetLeaseSnapshot(key)
	if !ok || snap2.PolicyVersion != 2 {
		t.Fatalf("expected gw-2 lease at PolicyVersion 2, got ok=%v snap=%+v", ok, snap2)
	}
	peerCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(gossip.PeerIDHeader, "gw-3", gossip.PeerSecretHeader, secret))
	staleLoanResp, err := mgrs[1].Loans.RequestLoan(peerCtx, &sentinelv1.RequestLoanRequest{
		BorrowerNodeId: "gw-3", BorrowerEpoch: 1, TenantId: "t1", RouteId: "r1", PolicyId: "p-ver",
		PolicyVersion: 1, WindowStart: timestamppb.New(snap2.WindowStart), WindowEnd: timestamppb.New(snap2.WindowEnd),
		RequestedAmount: 2, IdempotencyKey: "stale-v1-loan", LoanId: "stale-v1-loan",
	})
	if err != nil || staleLoanResp.Granted || staleLoanResp.RejectionReason != "POLICY_VERSION_MISMATCH" {
		t.Fatalf("expected POLICY_VERSION_MISMATCH on stale v1 borrow, got err=%v resp=%+v", err, staleLoanResp)
	}

	// Verify stale v1 UpsertLease cannot downgrade v2!
	engines[0].UpsertLease(key, cfgV1, tokenbucket.LeaseState{
		LeaseID: "stale-v1-lease", PolicyID: "p-ver", PolicyVersion: 1, FencingToken: 99,
		WindowStart: snap2.WindowStart, WindowEnd: snap2.WindowEnd, ExpiresAt: snap2.ExpiresAt,
		Allocated: 100, EnforcementMode: cfgV1.EnforcementMode,
	})
	snap1, _ := engines[0].GetLeaseSnapshot(key)
	if snap1.PolicyVersion != 2 {
		t.Fatalf("stale v1 UpsertLease downgraded PolicyVersion to %d", snap1.PolicyVersion)
	}

	// Phase 2 (v2): drain remaining capacity across all 3 nodes + any additional strict v2 lease grants from Arbiter.
	var phase2Allowed int64
	for step := 0; step < 50; step++ {
		for i := 0; i < 3; i++ {
			if engines[i].Allow(key, cfgV2, 1).Allowed {
				phase2Allowed++
			} else if resp, err := arbiter.AcquireLease(ctx, &sentinelv1.AcquireLeaseRequest{
				GatewayId: fmt.Sprintf("gw-%d", i+1), NodeEpoch: 1, TenantId: "t1", RouteId: "r1", PolicyId: "p-ver",
				PolicyVersion: 2, RequestedAmount: 10, IdempotencyKey: fmt.Sprintf("v2-acq-%d-%d", i, step),
			}); err == nil && resp.Granted {
				l := resp.Lease
				engines[i].UpsertLease(key, cfgV2, tokenbucket.LeaseState{
					LeaseID: l.LeaseId, PolicyID: l.PolicyId, PolicyVersion: l.PolicyVersion, FencingToken: l.FencingToken,
					WindowStart: l.WindowStart.AsTime(), WindowEnd: l.WindowEnd.AsTime(), ExpiresAt: l.ExpiresAt.AsTime(),
					Allocated: l.AllocatedAmount, StandbyAllocated: l.StandbyAllowance, EnforcementMode: cfgV2.EnforcementMode,
				})
				if engines[i].Allow(key, cfgV2, 1).Allowed {
					phase2Allowed++
				}
			}
		}
	}

	total := phase1Allowed + phase2Allowed
	// Combined distributed spend under v1 (25 regular granted before v2 cap) + any v2 grants up to strict quota=30 must never exceed 30!
	if total > 30 {
		t.Fatalf("policy-version transition violated reduced strict quota=30: total=%d (p1=%d, p2=%d)", total, phase1Allowed, phase2Allowed)
	}
	t.Logf("policy transition BOUNDED_20(60)->STRICT(30) verified: p1=%d p2=%d total=%d <= 30", phase1Allowed, phase2Allowed, total)
}
