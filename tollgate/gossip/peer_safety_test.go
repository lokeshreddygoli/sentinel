package gossip_test

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/gossip"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type scriptablePeerServer struct {
	sentinelv1.UnimplementedPeerLoanServiceServer

	mu         sync.Mutex
	delegate   sentinelv1.PeerLoanServiceServer
	grantMut   func(req *sentinelv1.RequestLoanRequest) *sentinelv1.RequestLoanResponse
	failAck    atomic.Int32
	failReturn atomic.Int32

	reqCount    atomic.Int32
	ackCount    atomic.Int32
	returnCount atomic.Int32
	lastReturn  *sentinelv1.ReturnLoanRequest
}

func (s *scriptablePeerServer) RequestLoan(ctx context.Context, req *sentinelv1.RequestLoanRequest) (*sentinelv1.RequestLoanResponse, error) {
	s.reqCount.Add(1)
	if s.grantMut != nil {
		return s.grantMut(req), nil
	}
	return s.delegate.RequestLoan(ctx, req)
}

func (s *scriptablePeerServer) AckLoanGrant(ctx context.Context, req *sentinelv1.AckLoanGrantRequest) (*sentinelv1.AckLoanGrantResponse, error) {
	s.ackCount.Add(1)
	if s.failAck.Load() > 0 {
		s.failAck.Add(-1)
		return nil, status.Error(codes.Unavailable, "simulated dropped ack")
	}
	return s.delegate.AckLoanGrant(ctx, req)
}

func (s *scriptablePeerServer) ReturnLoan(ctx context.Context, req *sentinelv1.ReturnLoanRequest) (*sentinelv1.ReturnLoanResponse, error) {
	s.returnCount.Add(1)
	s.mu.Lock()
	s.lastReturn = &sentinelv1.ReturnLoanRequest{
		LoanId:         req.LoanId,
		BorrowerNodeId: req.BorrowerNodeId,
		BorrowerEpoch:  req.BorrowerEpoch,
		ConsumedAmount: req.ConsumedAmount,
		UnusedAmount:   req.UnusedAmount,
		IdempotencyKey: req.IdempotencyKey,
	}
	s.mu.Unlock()

	// Allow delegate to commit ReturnLoan first, then simulate dropped response if requested!
	var resp *sentinelv1.ReturnLoanResponse
	var err error
	if s.delegate != nil {
		resp, err = s.delegate.ReturnLoan(ctx, req)
	}
	if s.failReturn.Load() > 0 {
		s.failReturn.Add(-1)
		return nil, status.Error(codes.Unavailable, "simulated lost return response")
	}
	if s.delegate != nil {
		return resp, err
	}
	return &sentinelv1.ReturnLoanResponse{Reconciled: true}, nil
}

func startScriptablePeerGRPC(t *testing.T, srv sentinelv1.PeerLoanServiceServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	sentinelv1.RegisterPeerLoanServiceServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.GracefulStop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func currentAlignedWindow() (time.Time, time.Time) {
	now := time.Now().UTC()
	ws := time.Unix((now.Unix()/300)*300, 0).UTC()
	return ws, ws.Add(300 * time.Second)
}

func TestTryBorrowValidatesFullResponseAndWithholdsRefundOnMalformedOrReplay(t *testing.T) {
	ctx := context.Background()
	ws, we := currentAlignedWindow()
	exp := we
	spec := &sentinelv1.PolicySpec{
		TenantId: "t-sec", RouteId: "r-sec", PolicyId: "p-sec",
		Version: 2, RequestsPerSecond: 1000, BurstCapacity: 100,
		QuotaLimit: 50, QuotaWindowSeconds: 300, RequestCost: 1,
		EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT,
		Enabled:         true,
	}
	key := tokenbucket.BucketKey{TenantID: "t-sec", PolicyID: "p-sec", RouteID: "r-sec"}

	baseGrant := func(req *sentinelv1.RequestLoanRequest) *sentinelv1.LoanGrant {
		return &sentinelv1.LoanGrant{
			LoanId:         req.LoanId,
			LenderNodeId:   "gw-lender",
			LenderEpoch:    1,
			BorrowerNodeId: "gw-borrower",
			BorrowerEpoch:  7,
			SourceLeaseId:  "lease-lender-1",
			TenantId:       spec.TenantId,
			RouteId:        key.RouteID,
			PolicyId:       spec.PolicyId,
			PolicyVersion:  spec.Version,
			WindowStart:    timestamppb.New(ws),
			WindowEnd:      timestamppb.New(we),
			GrantedAmount:  4,
			ExpiresAt:      timestamppb.New(exp),
		}
	}

	malformedCases := []struct {
		name   string
		mutate func(g *sentinelv1.LoanGrant)
	}{
		{name: "wrong-loan-id", mutate: func(g *sentinelv1.LoanGrant) { g.LoanId = "forged-other-loan" }},
		{name: "empty-loan-id", mutate: func(g *sentinelv1.LoanGrant) { g.LoanId = "" }},
		{name: "wrong-borrower-id", mutate: func(g *sentinelv1.LoanGrant) { g.BorrowerNodeId = "gw-evil" }},
		{name: "wrong-borrower-epoch", mutate: func(g *sentinelv1.LoanGrant) { g.BorrowerEpoch = 6 }},
		{name: "wrong-lender-id", mutate: func(g *sentinelv1.LoanGrant) { g.LenderNodeId = "gw-imposter" }},
		{name: "wrong-tenant-id", mutate: func(g *sentinelv1.LoanGrant) { g.TenantId = "other-tenant" }},
		{name: "wrong-route-id", mutate: func(g *sentinelv1.LoanGrant) { g.RouteId = "other-route" }},
		{name: "wrong-policy-id", mutate: func(g *sentinelv1.LoanGrant) { g.PolicyId = "other-policy" }},
		{name: "wrong-policy-version", mutate: func(g *sentinelv1.LoanGrant) { g.PolicyVersion = 1 }},
		{name: "missing-source-lease", mutate: func(g *sentinelv1.LoanGrant) { g.SourceLeaseId = "" }},
		{name: "non-positive-amount", mutate: func(g *sentinelv1.LoanGrant) { g.GrantedAmount = 0 }},
		{name: "excessive-granted-amount", mutate: func(g *sentinelv1.LoanGrant) { g.GrantedAmount = 999 }},
		{name: "wrong-window-start", mutate: func(g *sentinelv1.LoanGrant) { g.WindowStart = timestamppb.New(ws.Add(-time.Minute)) }},
		{name: "wrong-window-end", mutate: func(g *sentinelv1.LoanGrant) { g.WindowEnd = timestamppb.New(we.Add(time.Minute)) }},
		{name: "expired-grant", mutate: func(g *sentinelv1.LoanGrant) { g.ExpiresAt = timestamppb.New(ws.Add(-time.Second)) }},
		{name: "expiry-past-window-end", mutate: func(g *sentinelv1.LoanGrant) { g.ExpiresAt = timestamppb.New(we.Add(time.Second)) }},
	}

	for _, tc := range malformedCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &scriptablePeerServer{
				grantMut: func(req *sentinelv1.RequestLoanRequest) *sentinelv1.RequestLoanResponse {
					g := baseGrant(req)
					tc.mutate(g)
					return &sentinelv1.RequestLoanResponse{Granted: true, Loan: g}
				},
			}
			addr := startScriptablePeerGRPC(t, srv)
			eng := tokenbucket.NewEngine(tokenbucket.WithNodeIdentity("gw-borrower", 7))
			mem := gossip.NewStaticTestMembership("gw-borrower", gossip.PeerMeta{GatewayID: "gw-lender", NodeEpoch: 1, PeerRPCAddr: addr})
			lm := gossip.NewLoanManager(gossip.PeerLoanConfig{
				GatewayID: "gw-borrower", NodeEpoch: 7, DefaultBorrowAmount: 5, AllowInsecureDevAuth: true, SharedSecret: "dev",
			}, eng, mem, nil)
			defer lm.Stop()

			if lm.TryBorrow(ctx, key, spec) {
				t.Fatalf("%s: expected malformed grant rejected by TryBorrow", tc.name)
			}
			if srv.ackCount.Load() != 0 {
				t.Fatalf("%s: expected 0 AckLoanGrant calls on invalid grant, got %d", tc.name, srv.ackCount.Load())
			}
			if srv.returnCount.Load() != 0 {
				t.Fatalf("%s: expected 0 automatic full-unused ReturnLoan calls on invalid grant, got %d", tc.name, srv.returnCount.Load())
			}
		})
	}

	// Malformed replay referencing an ALREADY PARTIALLY CONSUMED loan ID must NEVER return consumed credits unused!
	t.Run("malformed-replay-never-returns-partially-consumed-loan", func(t *testing.T) {
		clk := tokenbucket.NewFakeClock(ws.Add(5 * time.Second))
		eng := tokenbucket.NewEngine(tokenbucket.WithClock(clk), tokenbucket.WithNodeIdentity("gw-borrower", 7))
		cfg := tokenbucket.RateConfig{
			RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1, EnforcementMode: tokenbucket.ModeStrict,
			QuotaLimit: 50, QuotaWindowSeconds: 60, PolicyVersion: 2, Enabled: true,
		}
		if res := eng.ApplyBorrowedLoan(key, cfg, tokenbucket.BorrowedLoan{
			LoanID: "existing-partial-loan", BorrowerNodeID: "gw-borrower", BorrowerEpoch: 7,
			LenderNodeID: "gw-lender", SourceLeaseID: "lease-lender-1", PolicyVersion: 2,
			WindowStart: ws, WindowEnd: we, ExpiresAt: exp, GrantedAmount: 4,
		}); !res.Applied {
			t.Fatal("failed setup ApplyBorrowedLoan")
		}
		// Spend 2 out of 4 borrowed credits.
		for i := 0; i < 2; i++ {
			if d := eng.Allow(key, cfg, 1); !d.Allowed {
				t.Fatalf("expected allow %d", i)
			}
		}

		srv := &scriptablePeerServer{
			grantMut: func(req *sentinelv1.RequestLoanRequest) *sentinelv1.RequestLoanResponse {
				g := baseGrant(req)
				g.LoanId = "existing-partial-loan" // replay of already consumed LoanID with bogus wrong RouteId
				g.RouteId = "bogus-route"
				return &sentinelv1.RequestLoanResponse{Granted: true, Loan: g}
			},
		}
		addr := startScriptablePeerGRPC(t, srv)
		mem := gossip.NewStaticTestMembership("gw-borrower", gossip.PeerMeta{GatewayID: "gw-lender", NodeEpoch: 1, PeerRPCAddr: addr})
		lm := gossip.NewLoanManager(gossip.PeerLoanConfig{
			GatewayID: "gw-borrower", NodeEpoch: 7, DefaultBorrowAmount: 5, AllowInsecureDevAuth: true, SharedSecret: "dev",
		}, eng, mem, nil)
		defer lm.Stop()

		if lm.TryBorrow(ctx, key, spec) {
			t.Fatal("expected malformed replay rejected")
		}
		if srv.returnCount.Load() != 0 {
			t.Fatalf("malformed replay triggered forbidden ReturnLoan: count=%d", srv.returnCount.Load())
		}
		// Exact remaining capacity must remain 2 (neither doubled nor zeroed).
		for i := 0; i < 2; i++ {
			if d := eng.Allow(key, cfg, 1); !d.Allowed {
				t.Fatalf("expected existing partial credit %d preserved", i)
			}
		}
		if d := eng.Allow(key, cfg, 1); d.Allowed {
			t.Fatalf("expected exact 4th credit cap exhausted, got %+v", d)
		}
	})
}

func TestTryBorrowCapacityExceededWithholdsRefundInsteadOfAllowingLaterReplay(t *testing.T) {
	ctx := context.Background()
	ws, we := currentAlignedWindow()
	spec := &sentinelv1.PolicySpec{
		TenantId: "t-full", RouteId: "r-full", PolicyId: "p-full",
		Version: 1, RequestsPerSecond: 1000, BurstCapacity: 100,
		QuotaLimit: 50, QuotaWindowSeconds: 300, RequestCost: 1,
		EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT,
		Enabled:         true,
	}
	key := tokenbucket.BucketKey{TenantID: "t-full", PolicyID: "p-full", RouteID: "r-full"}
	cfg := tokenbucket.RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1, EnforcementMode: tokenbucket.ModeStrict,
		QuotaLimit: 50, QuotaWindowSeconds: 300, PolicyVersion: 1, Enabled: true,
	}

	// Real lender holds 10 tokens.
	lenderEng := tokenbucket.NewEngine(tokenbucket.WithNodeIdentity("gw-lender", 1))
	lenderEng.UpsertLease(key, cfg, tokenbucket.LeaseState{
		LeaseID: "lease-lender-cap", PolicyID: "p-full", PolicyVersion: 1, FencingToken: 1,
		WindowStart: ws, WindowEnd: we, ExpiresAt: we, Allocated: 10, EnforcementMode: tokenbucket.ModeStrict,
	})
	lenderLM := gossip.NewLoanManager(gossip.PeerLoanConfig{
		GatewayID: "gw-lender", NodeEpoch: 1, LoanTTL: 20 * time.Millisecond, ExpiryGrace: 20 * time.Millisecond,
		AllowInsecureDevAuth: true, SharedSecret: "dev",
	}, lenderEng, nil, nil)
	spySrv := &scriptablePeerServer{delegate: lenderLM}
	addr := startScriptablePeerGRPC(t, spySrv)

	// Borrower has MaxRetiredPerShard=1 and that 1 slot is ALREADY full!
	borrowerEng := tokenbucket.NewEngine(
		tokenbucket.WithNodeIdentity("gw-borrower", 1),
		tokenbucket.WithMaxRetiredPerShard(1),
		tokenbucket.WithMaxBucketsPerShard(4),
	)
	if res := borrowerEng.ApplyBorrowedLoan(key, cfg, tokenbucket.BorrowedLoan{
		LoanID: "fill-slot-1", BorrowerNodeID: "gw-borrower", BorrowerEpoch: 1,
		LenderNodeID: "gw-lender", SourceLeaseID: "lease-lender-cap", PolicyVersion: 1,
		WindowStart: ws, WindowEnd: we, ExpiresAt: we, GrantedAmount: 1,
	}); !res.Applied {
		t.Fatalf("failed setup tombstone fill: %+v", res)
	}

	mem := gossip.NewStaticTestMembership("gw-borrower", gossip.PeerMeta{GatewayID: "gw-lender", NodeEpoch: 1, PeerRPCAddr: addr})
	borrowerLM := gossip.NewLoanManager(gossip.PeerLoanConfig{
		GatewayID: "gw-borrower", NodeEpoch: 1, DefaultBorrowAmount: 4, AllowInsecureDevAuth: true, SharedSecret: "dev",
	}, borrowerEng, mem, nil)
	defer borrowerLM.Stop()

	if borrowerLM.TryBorrow(ctx, key, spec) {
		t.Fatal("expected TryBorrow to reject loan when tombstone capacity is full")
	}
	if spySrv.ackCount.Load() != 0 {
		t.Fatalf("expected 0 ack RPCs on TOMBSTONE_CAPACITY_EXCEEDED, got %d", spySrv.ackCount.Load())
	}
	if spySrv.returnCount.Load() != 0 {
		t.Fatalf("MUST withhold ReturnLoan refund when terminal tombstone cannot be established, got %d returns", spySrv.returnCount.Load())
	}

	// Lender conservatively retains LoanedOut=4 and retires into EXPIRED_UNCERTAIN upon expiry.
	time.Sleep(60 * time.Millisecond)
	if expired := lenderEng.ExpireUncertainLentLoans(20 * time.Millisecond); expired != 1 {
		t.Fatalf("expected unreturned uncertain loan retired cleanly, expired=%d", expired)
	}
	snap, _ := lenderEng.GetLeaseSnapshot(key)
	if snap.LoanedOut != 4 {
		t.Fatalf("expected withheld LoanedOut=4 never auto-reclaimed on lender, got %d", snap.LoanedOut)
	}
}

func TestLostAckLostReturnDuplicateReturnAndPolicyChangeDuringReconciliation(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	ws := time.Unix((now.Unix()/300)*300, 0).UTC()
	we := ws.Add(300 * time.Second)
	clk := tokenbucket.NewFakeClock(now)
	key := tokenbucket.BucketKey{TenantID: "t-recon", PolicyID: "p-recon", RouteID: "r-recon"}
	cfgV1 := tokenbucket.RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1, EnforcementMode: tokenbucket.ModeBounded20,
		QuotaLimit: 10, QuotaWindowSeconds: 300, PolicyVersion: 1, Enabled: true,
	}
	specV1 := &sentinelv1.PolicySpec{
		TenantId: "t-recon", RouteId: "r-recon", PolicyId: "p-recon",
		Version: 1, RequestsPerSecond: 1000, BurstCapacity: 100, QuotaLimit: 10,
		QuotaWindowSeconds: 300, RequestCost: 1, EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_20,
		Enabled: true,
	}

	lenderEng := tokenbucket.NewEngine(tokenbucket.WithClock(clk), tokenbucket.WithNodeIdentity("gw-lender", 1))
	lenderEng.UpsertLease(key, cfgV1, tokenbucket.LeaseState{
		LeaseID: "lease-lender-r", PolicyID: "p-recon", PolicyVersion: 1, FencingToken: 1,
		WindowStart: ws, WindowEnd: we, ExpiresAt: we, Allocated: 10, EnforcementMode: tokenbucket.ModeBounded20,
	})
	lenderLM := gossip.NewLoanManager(gossip.PeerLoanConfig{
		GatewayID: "gw-lender", NodeEpoch: 1, LoanTTL: 30 * time.Second, ExpiryGrace: 5 * time.Second,
		AllowInsecureDevAuth: true, SharedSecret: "dev",
	}, lenderEng, nil, nil)

	srv := &scriptablePeerServer{delegate: lenderLM}
	srv.failAck.Store(1)    // Inject LOST ACK on initial borrow!
	srv.failReturn.Store(1) // Inject LOST RETURN RESPONSE on initial reconciliation return!
	addr := startScriptablePeerGRPC(t, srv)

	borrowerEng := tokenbucket.NewEngine(tokenbucket.WithClock(clk), tokenbucket.WithNodeIdentity("gw-borrower", 1))
	mem := gossip.NewStaticTestMembership("gw-borrower", gossip.PeerMeta{GatewayID: "gw-lender", NodeEpoch: 1, PeerRPCAddr: addr})
	borrowerLM := gossip.NewLoanManager(gossip.PeerLoanConfig{
		GatewayID: "gw-borrower", NodeEpoch: 1, DefaultBorrowAmount: 4, AllowInsecureDevAuth: true, SharedSecret: "dev",
	}, borrowerEng, mem, nil)
	defer borrowerLM.Stop()

	// 1. TryBorrow succeeds locally even though AckLoanGrant fails ("lost ack").
	if !borrowerLM.TryBorrow(ctx, key, specV1) {
		t.Fatal("expected TryBorrow to succeed even when AckLoanGrant RPC failed")
	}
	if d := borrowerEng.Allow(key, cfgV1, 1); !d.Allowed || d.BorrowedUsed != 1 {
		t.Fatalf("expected 1 credit consumed on borrower despite lost ack, got %+v", d)
	}

	// 2. Policy transitions mid-flight from v1 BOUNDED_20(10) -> v2 STRICT(6) BEFORE reconciliation!
	cfgV2 := tokenbucket.RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1, EnforcementMode: tokenbucket.ModeStrict,
		QuotaLimit: 6, QuotaWindowSeconds: 120, PolicyVersion: 2, Enabled: true,
	}
	borrowerEng.ApplyPolicy(key, cfgV2)
	lenderEng.ApplyPolicy(key, cfgV2)

	// 3. First ReconcileOnce delivers ReturnLoan(consumed=1, unused=3) cleanly to lender,
	//    but response is LOST -> borrower keeps pendingReturns entry and retries.
	borrowerLM.ReconcileOnce(ctx)
	if srv.returnCount.Load() != 1 {
		t.Fatalf("expected first ReturnLoan attempt during reconciliation, got %d", srv.returnCount.Load())
	}
	time.Sleep(550 * time.Millisecond)

	// 4. Second ReconcileOnce retries ReturnLoan ("duplicate return" after lost response):
	//    lender responds Duplicate=true, Reconciled=true and MUST NOT double-credit LoanedOut!
	borrowerLM.ReconcileOnce(ctx)
	if srv.returnCount.Load() != 2 {
		t.Fatalf("expected duplicate retry ReturnLoan, got %d", srv.returnCount.Load())
	}

	snap, ok := lenderEng.GetLeaseSnapshot(key)
	if !ok || snap.LoanedOut != 1 {
		t.Fatalf("expected lender LoanedOut=1 (exact 1 consumed preserved, 3 unused returned ONCE), ok=%v snap=%+v", ok, snap)
	}

	// Drain all remaining capacity on lender under v2 STRICT(6): lender can spend at most 5 (total 1 + 5 = 6 <= 6)!
	var lenderSpent int64
	for i := 0; i < 10; i++ {
		if d := lenderEng.Allow(key, cfgV2, 1); d.Allowed {
			lenderSpent++
		}
	}
	if 1+lenderSpent > 6 {
		t.Fatalf("policy change during reconciliation violated strict cap=6: borrower=1 lender=%d", lenderSpent)
	}
}

func TestRestartDuringOutstandingLoanPreservesConservationWithoutRefund(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	ws := time.Unix((now.Unix()/300)*300, 0).UTC()
	we := ws.Add(300 * time.Second)
	key := tokenbucket.BucketKey{TenantID: "t-rst", PolicyID: "p-rst", RouteID: "r-rst"}
	cfg := tokenbucket.RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1, EnforcementMode: tokenbucket.ModeStrict,
		QuotaLimit: 10, QuotaWindowSeconds: 300, PolicyVersion: 1, Enabled: true,
	}
	spec := &sentinelv1.PolicySpec{
		TenantId: "t-rst", RouteId: "r-rst", PolicyId: "p-rst",
		Version: 1, RequestsPerSecond: 1000, BurstCapacity: 100, QuotaLimit: 10,
		QuotaWindowSeconds: 300, RequestCost: 1, EnforcementMode: sentinelv1.EnforcementMode_ENFORCEMENT_MODE_STRICT,
		Enabled: true,
	}

	lenderEng := tokenbucket.NewEngine(tokenbucket.WithNodeIdentity("gw-lender", 1))
	lenderEng.UpsertLease(key, cfg, tokenbucket.LeaseState{
		LeaseID: "lease-lender-rst", PolicyID: "p-rst", PolicyVersion: 1, FencingToken: 1,
		WindowStart: ws, WindowEnd: we, ExpiresAt: we, Allocated: 10, EnforcementMode: tokenbucket.ModeStrict,
	})
	lenderLM := gossip.NewLoanManager(gossip.PeerLoanConfig{
		GatewayID: "gw-lender", NodeEpoch: 1, LoanTTL: 25 * time.Millisecond, ExpiryGrace: 20 * time.Millisecond,
		AllowInsecureDevAuth: true, SharedSecret: "dev",
	}, lenderEng, nil, nil)
	srv := &scriptablePeerServer{delegate: lenderLM}
	addr := startScriptablePeerGRPC(t, srv)

	// Borrower at epoch 1 borrows 4 tokens and spends 2 before crashing.
	eng1 := tokenbucket.NewEngine(tokenbucket.WithNodeIdentity("gw-borrower", 1))
	mem1 := gossip.NewStaticTestMembership("gw-borrower", gossip.PeerMeta{GatewayID: "gw-lender", NodeEpoch: 1, PeerRPCAddr: addr})
	lm1 := gossip.NewLoanManager(gossip.PeerLoanConfig{
		GatewayID: "gw-borrower", NodeEpoch: 1, DefaultBorrowAmount: 4, AllowInsecureDevAuth: true, SharedSecret: "dev",
	}, eng1, mem1, nil)
	if !lm1.TryBorrow(ctx, key, spec) {
		t.Fatal("expected epoch-1 TryBorrow to succeed")
	}
	var borrowerSpent int64
	for i := 0; i < 2; i++ {
		if d := eng1.Allow(key, cfg, 1); d.Allowed {
			borrowerSpent++
		}
	}
	lm1.Stop()

	// Process restarts at epoch 2 (fresh in-memory Engine): replaying old epoch-1 grant MUST fail and never restore budget!
	eng2 := tokenbucket.NewEngine(tokenbucket.WithNodeIdentity("gw-borrower", 2))
	res := eng2.ApplyBorrowedLoan(key, cfg, tokenbucket.BorrowedLoan{
		LoanID: "stale-epoch1-replay", BorrowerNodeID: "gw-borrower", BorrowerEpoch: 1,
		LenderNodeID: "gw-lender", SourceLeaseID: "lease-lender-rst", PolicyVersion: 1,
		WindowStart: ws, WindowEnd: we, ExpiresAt: we, GrantedAmount: 4,
	})
	if res.Applied || res.Reason != "BORROWER_EPOCH_MISMATCH" {
		t.Fatalf("expected post-restart epoch-1 grant rejected, got %+v", res)
	}

	// Lender expires unreturned epoch-1 loan conservatively -> total lender+borrower stays <= 10!
	time.Sleep(60 * time.Millisecond)
	lenderEng.ExpireUncertainLentLoans(20 * time.Millisecond)
	var lenderSpent int64
	for i := 0; i < 20; i++ {
		if d := lenderEng.Allow(key, cfg, 1); d.Allowed {
			lenderSpent++
		}
	}
	if borrowerSpent+lenderSpent > 10 {
		t.Fatalf("conservation violated across crash/restart during outstanding loan: borrower=%d lender=%d > 10", borrowerSpent, lenderSpent)
	}
}
