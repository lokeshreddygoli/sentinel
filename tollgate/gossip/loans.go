package gossip

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	PeerIDHeader     = "x-sentinel-peer-id"
	PeerSecretHeader = "x-sentinel-peer-secret"
	spiffeGWPrefix   = "spiffe://sentinel/gateway/"
)

type authPeerCtxKey struct{}

// PeerLoanConfig configures authenticated peer-to-peer quota borrowing & reconciliation.
type PeerLoanConfig struct {
	GatewayID            string
	NodeEpoch            int64
	PeerRPCAddr          string
	LoanTTL              time.Duration
	ExpiryGrace          time.Duration
	DefaultBorrowAmount  int64
	AllowInsecureDevAuth bool
	SharedSecret         string
	TLSEnabled           bool
	CertPath             string
	KeyPath              string
	TrustCAPath          string
	Dialer               func(ctx context.Context, addr string) (*grpc.ClientConn, error)
}

type loanLocator struct {
	key            tokenbucket.BucketKey
	sourceLeaseID  string
	borrowerNodeID string
	borrowerEpoch  int64
	expiresAt      time.Time
}

type pendingReturn struct {
	loan        tokenbucket.BorrowedLoan
	lenderAddr  string
	idempotency string
	nextAttempt time.Time
}

type reqIdemKey struct {
	borrowerID    string
	borrowerEpoch int64
	idemKey       string
}

type cachedLoanEntry struct {
	fingerprint string
	resp        *sentinelv1.RequestLoanResponse
	expiresAt   time.Time
}

// LoanManager hosts PeerLoanService for inbound loan requests/returns and executes outbound
// borrowing and single-owner loan return reconciliation.
type LoanManager struct {
	sentinelv1.UnimplementedPeerLoanServiceServer

	cfg        PeerLoanConfig
	engine     *tokenbucket.Engine
	membership *Membership
	logger     *slog.Logger

	grpcSrv *grpc.Server
	lis     net.Listener

	mu                sync.Mutex
	inFlightIdem      map[reqIdemKey]chan struct{}
	reqIdemCache      map[reqIdemKey]cachedLoanEntry
	loanIndex         map[string]loanLocator
	lenderAddrByID    map[string]string
	pendingReturns    map[string]*pendingReturn
	invalidQuarantine map[string]time.Time
	inFlightBorrow    map[tokenbucket.BucketKey]bool
	borrowCooldown    map[tokenbucket.BucketKey]time.Time
	borrowSeq         int64
	conns             map[string]*grpc.ClientConn
}

// NewLoanManager builds a peer loan server and client coordinator.
func NewLoanManager(cfg PeerLoanConfig, engine *tokenbucket.Engine, membership *Membership, logger *slog.Logger) *LoanManager {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.LoanTTL <= 0 {
		cfg.LoanTTL = 10 * time.Second
	}
	if cfg.ExpiryGrace <= 0 {
		cfg.ExpiryGrace = 2 * time.Second
	}
	if cfg.DefaultBorrowAmount <= 0 {
		cfg.DefaultBorrowAmount = 10
	}
	return &LoanManager{
		cfg:               cfg,
		engine:            engine,
		membership:        membership,
		logger:            logger,
		inFlightIdem:      make(map[reqIdemKey]chan struct{}),
		reqIdemCache:      make(map[reqIdemKey]cachedLoanEntry),
		loanIndex:         make(map[string]loanLocator),
		lenderAddrByID:    make(map[string]string),
		pendingReturns:    make(map[string]*pendingReturn),
		invalidQuarantine: make(map[string]time.Time),
		inFlightBorrow:    make(map[tokenbucket.BucketKey]bool),
		borrowCooldown:    make(map[tokenbucket.BucketKey]time.Time),
		conns:             make(map[string]*grpc.ClientConn),
	}
}

// StartServer starts the PeerLoanService gRPC server on listenAddr (e.g. ":9092" or "127.0.0.1:0").
func (m *LoanManager) StartServer(listenAddr string) (string, error) {
	if !m.cfg.TLSEnabled && !m.cfg.AllowInsecureDevAuth {
		return "", errors.New("insecure peer gRPC forbidden outside explicit dev mode")
	}
	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return "", fmt.Errorf("listen peer rpc %s: %w", listenAddr, err)
	}
	var opts []grpc.ServerOption
	if m.cfg.TLSEnabled {
		tlsCfg, err := buildServerMTLS(m.cfg.CertPath, m.cfg.KeyPath, m.cfg.TrustCAPath)
		if err != nil {
			_ = lis.Close()
			return "", err
		}
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	opts = append(opts, grpc.UnaryInterceptor(m.peerAuthInterceptor))

	srv := grpc.NewServer(opts...)
	sentinelv1.RegisterPeerLoanServiceServer(srv, m)

	m.mu.Lock()
	m.lis = lis
	m.grpcSrv = srv
	m.mu.Unlock()

	go func() {
		if serveErr := srv.Serve(lis); serveErr != nil {
			m.logger.Debug("peer rpc server stopped", "error", serveErr)
		}
	}()
	return lis.Addr().String(), nil
}

// RegisterTestConnection registers a pre-built ClientConn for bufconn/in-memory testing.
func (m *LoanManager) RegisterTestConnection(addr string, conn *grpc.ClientConn) {
	m.mu.Lock()
	m.conns[addr] = conn
	m.mu.Unlock()
}

func (m *LoanManager) Stop() {
	m.mu.Lock()
	srv := m.grpcSrv
	conns := m.conns
	m.conns = make(map[string]*grpc.ClientConn)
	m.mu.Unlock()

	if srv != nil {
		srv.GracefulStop()
	}
	for _, cc := range conns {
		_ = cc.Close()
	}
}

func (m *LoanManager) peerAuthInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if m.cfg.TLSEnabled {
		p, ok := grpcpeer.FromContext(ctx)
		if !ok || p.AuthInfo == nil {
			return nil, status.Error(codes.Unauthenticated, "peer mTLS transport required")
		}
		tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
		if !ok || len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
			return nil, status.Error(codes.Unauthenticated, "missing verified peer mTLS certificate chain")
		}
		certID := extractCertGatewayID(tlsInfo.State.VerifiedChains[0][0])
		if certID == "" {
			return nil, status.Error(codes.Unauthenticated, "peer mTLS certificate missing gateway SPIFFE SAN or CN identity")
		}
		return handler(context.WithValue(ctx, authPeerCtxKey{}, certID), req)
	}
	if !m.cfg.AllowInsecureDevAuth {
		return nil, status.Error(codes.Unauthenticated, "peer mTLS required")
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing peer metadata")
	}
	if m.cfg.SharedSecret != "" {
		vals := md.Get(PeerSecretHeader)
		if len(vals) == 0 || subtle.ConstantTimeCompare([]byte(vals[0]), []byte(m.cfg.SharedSecret)) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid peer secret")
		}
	}
	peerIDs := md.Get(PeerIDHeader)
	if len(peerIDs) == 0 || strings.TrimSpace(peerIDs[0]) == "" {
		return nil, status.Error(codes.Unauthenticated, "missing peer gateway identity metadata")
	}
	return handler(context.WithValue(ctx, authPeerCtxKey{}, strings.TrimSpace(peerIDs[0])), req)
}

func requireMatchingCallerIdentity(ctx context.Context, claimedBorrower string, enforceUnset bool) error {
	authID, hasAuth := ctx.Value(authPeerCtxKey{}).(string)
	if !hasAuth {
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if peerIDs := md.Get(PeerIDHeader); len(peerIDs) > 0 && strings.TrimSpace(peerIDs[0]) != "" {
				authID = strings.TrimSpace(peerIDs[0])
				hasAuth = true
			}
		}
	}
	if !hasAuth {
		if enforceUnset {
			return status.Error(codes.Unauthenticated, "missing authenticated peer identity")
		}
		return nil
	}
	if authID != claimedBorrower {
		return status.Errorf(codes.PermissionDenied, "peer identity %q cannot impersonate %q", authID, claimedBorrower)
	}
	return nil
}

func loanRequestFingerprint(req *sentinelv1.RequestLoanRequest) string {
	var ws, we int64
	if req.WindowStart != nil {
		ws = req.WindowStart.AsTime().UnixNano()
	}
	if req.WindowEnd != nil {
		we = req.WindowEnd.AsTime().UnixNano()
	}
	return fmt.Sprintf("%s|%s|%s|%d|%d|%d|%d|%s",
		req.TenantId, req.RouteId, req.PolicyId, req.PolicyVersion, ws, we, req.RequestedAmount, req.LoanId)
}

// RequestLoan handles an inbound borrow request atomically across idempotency checks, payload
// conflict detection, quota reservation, and outcome recording.
func (m *LoanManager) RequestLoan(ctx context.Context, req *sentinelv1.RequestLoanRequest) (*sentinelv1.RequestLoanResponse, error) {
	if req.BorrowerNodeId == "" || req.BorrowerEpoch < 1 || req.RequestedAmount <= 0 || req.IdempotencyKey == "" {
		return &sentinelv1.RequestLoanResponse{Granted: false, RejectionReason: "INVALID_LOAN_REQUEST"}, nil
	}
	if err := requireMatchingCallerIdentity(ctx, req.BorrowerNodeId, m.cfg.TLSEnabled); err != nil {
		return nil, err
	}

	key := tokenbucket.BucketKey{
		TenantID: req.TenantId,
		PolicyID: req.PolicyId,
		RouteID:  req.RouteId,
	}
	rk := reqIdemKey{borrowerID: req.BorrowerNodeId, borrowerEpoch: req.BorrowerEpoch, idemKey: req.IdempotencyKey}
	fp := loanRequestFingerprint(req)

	m.mu.Lock()
	for {
		if ch, busy := m.inFlightIdem[rk]; busy {
			m.mu.Unlock()
			select {
			case <-ch:
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			m.mu.Lock()
			continue
		}
		if prev, ok := m.reqIdemCache[rk]; ok {
			m.mu.Unlock()
			if prev.fingerprint != fp {
				return nil, status.Errorf(codes.AlreadyExists, "idempotency key %q reused with conflicting loan request payload", req.IdempotencyKey)
			}
			return prev.resp, nil
		}
		break
	}
	doneCh := make(chan struct{})
	m.inFlightIdem[rk] = doneCh
	m.mu.Unlock()

	var (
		recordedResp *sentinelv1.RequestLoanResponse
		recordExpiry = time.Now().UTC().Add(5 * time.Minute)
		locator      *loanLocator
		locatorID    string
	)
	defer func() {
		m.mu.Lock()
		if recordedResp != nil {
			m.reqIdemCache[rk] = cachedLoanEntry{
				fingerprint: fp,
				resp:        recordedResp,
				expiresAt:   recordExpiry,
			}
		}
		if locator != nil && locatorID != "" {
			m.loanIndex[locatorID] = *locator
		}
		delete(m.inFlightIdem, rk)
		close(doneCh)
		m.mu.Unlock()
	}()

	snap, ok := m.engine.GetLeaseSnapshot(key)
	if !ok || snap.Closed {
		recordedResp = &sentinelv1.RequestLoanResponse{Granted: false, RejectionReason: "NO_ACTIVE_LEASE"}
		return recordedResp, nil
	}
	if req.WindowStart == nil || !snap.WindowStart.Equal(req.WindowStart.AsTime()) {
		recordedResp = &sentinelv1.RequestLoanResponse{Granted: false, RejectionReason: "WINDOW_MISMATCH"}
		return recordedResp, nil
	}
	if req.WindowEnd != nil && !snap.WindowEnd.Equal(req.WindowEnd.AsTime()) {
		recordedResp = &sentinelv1.RequestLoanResponse{Granted: false, RejectionReason: "WINDOW_END_MISMATCH"}
		return recordedResp, nil
	}
	if snap.PolicyVersion != req.PolicyVersion {
		recordedResp = &sentinelv1.RequestLoanResponse{Granted: false, RejectionReason: "POLICY_VERSION_MISMATCH"}
		return recordedResp, nil
	}

	now := time.Now().UTC()
	rem := snap.RegularRemaining(now)
	// Require lender to retain spare capacity (>= half or at least 1 token when rem > 1) unless rem == 1.
	maxLendable := rem / 2
	if maxLendable < 1 && rem >= 2 {
		maxLendable = 1
	}
	if maxLendable <= 0 {
		recordedResp = &sentinelv1.RequestLoanResponse{Granted: false, RejectionReason: "INSUFFICIENT_SPARE_CAPACITY"}
		return recordedResp, nil
	}
	grantAmt := req.RequestedAmount
	if grantAmt > maxLendable {
		grantAmt = maxLendable
	}

	loanID := req.LoanId
	if loanID == "" {
		loanID = newLoanID()
	}
	expiresAt := now.Add(m.cfg.LoanTTL)
	if expiresAt.After(snap.ExpiresAt) {
		expiresAt = snap.ExpiresAt
	}
	if expiresAt.After(snap.WindowEnd) {
		expiresAt = snap.WindowEnd
	}
	if !expiresAt.After(now) {
		recordedResp = &sentinelv1.RequestLoanResponse{Granted: false, RejectionReason: "LEASE_EXPIRED_OR_SKEW"}
		return recordedResp, nil
	}

	reservedSnap, lent, reserved := m.engine.ReserveForLoanWithEpoch(
		key, loanID, req.BorrowerNodeId, req.BorrowerEpoch, snap.WindowStart, req.PolicyVersion, grantAmt, expiresAt,
	)
	if !reserved {
		recordedResp = &sentinelv1.RequestLoanResponse{Granted: false, RejectionReason: "RESERVE_REJECTED"}
		return recordedResp, nil
	}

	resp := &sentinelv1.RequestLoanResponse{
		Granted: true,
		Loan: &sentinelv1.LoanGrant{
			LoanId:         lent.LoanID,
			LenderNodeId:   m.cfg.GatewayID,
			LenderEpoch:    m.cfg.NodeEpoch,
			BorrowerNodeId: req.BorrowerNodeId,
			BorrowerEpoch:  req.BorrowerEpoch,
			SourceLeaseId:  reservedSnap.LeaseID,
			TenantId:       req.TenantId,
			RouteId:        req.RouteId,
			PolicyId:       req.PolicyId,
			PolicyVersion:  req.PolicyVersion,
			WindowStart:    timestamppb.New(reservedSnap.WindowStart),
			WindowEnd:      timestamppb.New(reservedSnap.WindowEnd),
			GrantedAmount:  lent.Amount,
			ExpiresAt:      timestamppb.New(lent.ExpiresAt),
		},
	}

	locatorID = lent.LoanID
	locator = &loanLocator{
		key:            key,
		sourceLeaseID:  reservedSnap.LeaseID,
		borrowerNodeID: req.BorrowerNodeId,
		borrowerEpoch:  req.BorrowerEpoch,
		expiresAt:      reservedSnap.WindowEnd,
	}
	recordExpiry = reservedSnap.WindowEnd
	recordedResp = resp
	return resp, nil
}

// AckLoanGrant validates peer identity & ownership before promoting RESERVED_GRANTED to ACTIVE_GRANTED.
func (m *LoanManager) AckLoanGrant(ctx context.Context, req *sentinelv1.AckLoanGrantRequest) (*sentinelv1.AckLoanGrantResponse, error) {
	if req.LoanId == "" || req.BorrowerNodeId == "" || req.BorrowerEpoch < 1 {
		return &sentinelv1.AckLoanGrantResponse{Acknowledged: false}, nil
	}
	if err := requireMatchingCallerIdentity(ctx, req.BorrowerNodeId, m.cfg.TLSEnabled); err != nil {
		return nil, err
	}
	m.mu.Lock()
	loc, ok := m.loanIndex[req.LoanId]
	m.mu.Unlock()
	if !ok {
		return &sentinelv1.AckLoanGrantResponse{Acknowledged: false}, nil
	}
	if loc.borrowerNodeID != req.BorrowerNodeId || loc.borrowerEpoch != req.BorrowerEpoch {
		return nil, status.Error(codes.PermissionDenied, "loan ownership or epoch mismatch")
	}
	acked := m.engine.AckLentLoanForBorrower(loc.key, req.LoanId, req.BorrowerNodeId, req.BorrowerEpoch)
	return &sentinelv1.AckLoanGrantResponse{Acknowledged: acked}, nil
}

// ReturnLoan reconciles unused loaned capacity ONCE per unique loan_id without allowing double-credits
// or cross-gateway impersonation.
func (m *LoanManager) ReturnLoan(ctx context.Context, req *sentinelv1.ReturnLoanRequest) (*sentinelv1.ReturnLoanResponse, error) {
	if req.LoanId == "" || req.BorrowerNodeId == "" || req.BorrowerEpoch < 1 {
		return &sentinelv1.ReturnLoanResponse{Reconciled: false, RejectionReason: "INVALID_RETURN_REQUEST"}, nil
	}
	if err := requireMatchingCallerIdentity(ctx, req.BorrowerNodeId, m.cfg.TLSEnabled); err != nil {
		return nil, err
	}

	m.mu.Lock()
	loc, ok := m.loanIndex[req.LoanId]
	m.mu.Unlock()
	if !ok {
		return &sentinelv1.ReturnLoanResponse{Reconciled: false, RejectionReason: "LOAN_NOT_FOUND"}, nil
	}
	if loc.borrowerNodeID != req.BorrowerNodeId || loc.borrowerEpoch != req.BorrowerEpoch {
		return nil, status.Error(codes.PermissionDenied, "loan ownership or epoch mismatch")
	}

	reconciled, dup, returned, loanState, reason := m.engine.ReconcileReturnedLoanForBorrower(
		loc.key, req.LoanId, loc.sourceLeaseID, req.BorrowerNodeId, req.BorrowerEpoch, req.ConsumedAmount, req.UnusedAmount,
	)
	return &sentinelv1.ReturnLoanResponse{
		Reconciled:      reconciled,
		ReturnedAmount:  returned,
		RejectionReason: reason,
		Duplicate:       dup,
		LoanState:       string(loanState),
	}, nil
}

// TryBorrow attempts to borrow spare quota from alive SWIM peers for the specified bucket & policy.
func (m *LoanManager) TryBorrow(ctx context.Context, key tokenbucket.BucketKey, spec *sentinelv1.PolicySpec) bool {
	if m.membership == nil || spec == nil || !spec.Enabled {
		return false
	}
	now := time.Now().UTC()

	m.mu.Lock()
	if until, cool := m.borrowCooldown[key]; cool && now.Before(until) {
		m.mu.Unlock()
		return false
	}
	if m.inFlightBorrow[key] {
		m.mu.Unlock()
		return false
	}
	m.inFlightBorrow[key] = true
	m.borrowSeq++
	seq := m.borrowSeq
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.inFlightBorrow, key)
		m.mu.Unlock()
	}()

	winSec := spec.QuotaWindowSeconds
	if winSec < 1 {
		winSec = 60
	}
	winStart := time.Unix((now.Unix()/winSec)*winSec, 0).UTC()
	winEnd := winStart.Add(time.Duration(winSec) * time.Second)
	requested := m.cfg.DefaultBorrowAmount
	if spec.QuotaLimit > 0 && requested > spec.QuotaLimit {
		requested = spec.QuotaLimit
	}

	peers := m.membership.AlivePeers()
	for _, peer := range peers {
		client, err := m.peerClientForPeer(ctx, peer.PeerRPCAddr, peer.GatewayID)
		if err != nil {
			continue
		}
		loanID := newLoanID()
		idem := fmt.Sprintf("borrow:%s:%d:%d:%s", m.cfg.GatewayID, m.cfg.NodeEpoch, seq, peer.GatewayID)
		callCtx, cancel := context.WithTimeout(m.withPeerMetadata(ctx), 2*time.Second)
		resp, err := client.RequestLoan(callCtx, &sentinelv1.RequestLoanRequest{
			BorrowerNodeId:  m.cfg.GatewayID,
			BorrowerEpoch:   m.cfg.NodeEpoch,
			TenantId:        spec.TenantId,
			RouteId:         key.RouteID,
			PolicyId:        spec.PolicyId,
			PolicyVersion:   spec.Version,
			WindowStart:     timestamppb.New(winStart),
			WindowEnd:       timestamppb.New(winEnd),
			RequestedAmount: requested,
			IdempotencyKey:  idem,
			LoanId:          loanID,
		})
		cancel()
		if err != nil || !resp.GetGranted() || resp.GetLoan() == nil {
			continue
		}

		grant := resp.GetLoan()
		validGrant, rejectReason := validateBorrowGrantResponse(
			loanID, m.cfg.GatewayID, m.cfg.NodeEpoch, peer.GatewayID,
			spec, key.RouteID, winStart, winEnd, now, requested, grant,
		)
		if !validGrant {
			// Untrusted, malformed, stale, or mismatched grants MUST NEVER emit an automatic
			// full unused-quota ReturnLoan; quarantine and hold conservatively until peer expiry.
			m.recordQuarantinedGrant(grant.LoanId, peer.GatewayID, rejectReason, now.Add(2*time.Minute))
			continue
		}

		borrowed := tokenbucket.BorrowedLoan{
			LoanID:         grant.LoanId,
			BorrowerNodeID: m.cfg.GatewayID,
			BorrowerEpoch:  m.cfg.NodeEpoch,
			LenderNodeID:   grant.LenderNodeId,
			SourceLeaseID:  grant.SourceLeaseId,
			PolicyVersion:  grant.PolicyVersion,
			WindowStart:    grant.WindowStart.AsTime(),
			WindowEnd:      grant.WindowEnd.AsTime(),
			ExpiresAt:      grant.ExpiresAt.AsTime(),
			GrantedAmount:  grant.GrantedAmount,
		}

		// ApplyBorrowedLoan attaches credits locally BEFORE acknowledging so rejected capacity-full grants
		// never promote to ACTIVE_GRANTED.
		cfg := tokenbucket.RateConfig{
			RequestsPerSecond:  spec.RequestsPerSecond,
			BurstCapacity:      spec.BurstCapacity,
			RequestCost:        max64(1, spec.RequestCost),
			QuotaLimit:         spec.QuotaLimit,
			QuotaWindowSeconds: winSec,
			PolicyVersion:      spec.Version,
			Enabled:            spec.Enabled,
		}
		switch spec.EnforcementMode {
		case sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5:
			cfg.EnforcementMode = tokenbucket.ModeBounded5
		case sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_20:
			cfg.EnforcementMode = tokenbucket.ModeBounded20
		default:
			cfg.EnforcementMode = tokenbucket.ModeStrict
		}
		applyRes := m.engine.ApplyBorrowedLoan(key, cfg, borrowed)
		if applyRes.Applied {
			m.mu.Lock()
			m.lenderAddrByID[grant.LenderNodeId] = peer.PeerRPCAddr
			m.mu.Unlock()

			ackCtx, ackCancel := context.WithTimeout(m.withPeerMetadata(ctx), 1*time.Second)
			_, _ = client.AckLoanGrant(ackCtx, &sentinelv1.AckLoanGrantRequest{
				LoanId:         grant.LoanId,
				BorrowerNodeId: m.cfg.GatewayID,
				BorrowerEpoch:  m.cfg.NodeEpoch,
			})
			ackCancel()
			return true
		}
		// Only return unused capacity when an authoritative terminal tombstone was established on this node
		// for a never-accepted current-epoch grant. If terminal state could not be recorded (e.g., capacity exceeded)
		// or the loan was previously accepted/consumed, conservatively withhold the refund.
		if shouldSafelyReturnRejectedGrant(applyRes, grant, m.cfg.GatewayID, m.cfg.NodeEpoch) {
			retCtx, retCancel := context.WithTimeout(m.withPeerMetadata(ctx), 1*time.Second)
			_, _ = client.ReturnLoan(retCtx, &sentinelv1.ReturnLoanRequest{
				LoanId:         grant.LoanId,
				BorrowerNodeId: m.cfg.GatewayID,
				BorrowerEpoch:  m.cfg.NodeEpoch,
				ConsumedAmount: 0,
				UnusedAmount:   grant.GrantedAmount,
				IdempotencyKey: fmt.Sprintf("ret-unapplied:%s", grant.LoanId),
			})
			retCancel()
		} else {
			m.recordQuarantinedGrant(grant.LoanId, peer.GatewayID, applyRes.Reason, now.Add(2*time.Minute))
		}
	}

	m.mu.Lock()
	m.borrowCooldown[key] = now.Add(500 * time.Millisecond)
	m.mu.Unlock()
	return false
}

// RunReconciler periodically freezes expired/drained borrowed loans, transmits ReturnLoan RPCs,
// and retires expired unreturned lent loans into EXPIRED_UNCERTAIN without auto-reclaiming credits.
func (m *LoanManager) RunReconciler(ctx context.Context) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.ReconcileOnce(ctx)
		}
	}
}

// ReconcileOnce executes one pass of borrower freeze+return and lender conservative expiry.
func (m *LoanManager) ReconcileOnce(ctx context.Context) {
	frozen := m.engine.FreezeAllExpiredLoans()
	now := time.Now().UTC()

	m.mu.Lock()
	for _, item := range frozen {
		addr := m.lenderAddrByID[item.Loan.LenderNodeID]
		if _, exists := m.pendingReturns[item.Loan.LoanID]; !exists && addr != "" {
			m.pendingReturns[item.Loan.LoanID] = &pendingReturn{
				loan:        item.Loan,
				lenderAddr:  addr,
				idempotency: fmt.Sprintf("ret:%s", item.Loan.LoanID),
				nextAttempt: now,
			}
		}
	}
	toSend := make([]*pendingReturn, 0, len(m.pendingReturns))
	for _, pr := range m.pendingReturns {
		if !now.Before(pr.nextAttempt) {
			toSend = append(toSend, pr)
		}
	}
	m.mu.Unlock()

	for _, pr := range toSend {
		client, err := m.peerClientForPeer(ctx, pr.lenderAddr, pr.loan.LenderNodeID)
		if err != nil {
			pr.nextAttempt = now.Add(500 * time.Millisecond)
			continue
		}
		unused := pr.loan.Remaining()
		consumed := pr.loan.GrantedAmount - unused
		callCtx, cancel := context.WithTimeout(m.withPeerMetadata(ctx), 2*time.Second)
		resp, err := client.ReturnLoan(callCtx, &sentinelv1.ReturnLoanRequest{
			LoanId:         pr.loan.LoanID,
			BorrowerNodeId: m.cfg.GatewayID,
			BorrowerEpoch:  m.cfg.NodeEpoch,
			ConsumedAmount: consumed,
			UnusedAmount:   unused,
			IdempotencyKey: pr.idempotency,
		})
		cancel()
		if err != nil {
			pr.nextAttempt = now.Add(500 * time.Millisecond)
			continue
		}
		if resp.GetReconciled() ||
			resp.GetLoanState() == string(tokenbucket.LoanStateExpiredUncertain) ||
			!now.Before(pr.loan.WindowEnd.Add(m.cfg.ExpiryGrace+time.Minute)) {
			m.mu.Lock()
			delete(m.pendingReturns, pr.loan.LoanID)
			m.mu.Unlock()
		} else {
			pr.nextAttempt = now.Add(500 * time.Millisecond)
		}
	}

	m.engine.ExpireUncertainLentLoans(m.cfg.ExpiryGrace)

	pruneCutoff := now.Add(-(m.cfg.ExpiryGrace + 2*time.Minute))
	m.mu.Lock()
	for rk, ent := range m.reqIdemCache {
		if !ent.expiresAt.IsZero() && ent.expiresAt.Before(pruneCutoff) {
			delete(m.reqIdemCache, rk)
		}
	}
	for lid, loc := range m.loanIndex {
		if !loc.expiresAt.IsZero() && loc.expiresAt.Before(pruneCutoff) {
			delete(m.loanIndex, lid)
		}
	}
	for qid, until := range m.invalidQuarantine {
		if !until.After(now) {
			delete(m.invalidQuarantine, qid)
		}
	}
	m.mu.Unlock()
}

const maxQuarantineEntries = 1024

func (m *LoanManager) recordQuarantinedGrant(loanID, peerID, reason string, until time.Time) {
	m.logger.Warn("quarantined invalid or unrecorded loan grant without refunding",
		"loanId", loanID, "peerId", peerID, "reason", reason)
	if loanID == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.invalidQuarantine) >= maxQuarantineEntries {
		var oldestKey string
		var oldestTime time.Time
		now := time.Now().UTC()
		for k, exp := range m.invalidQuarantine {
			if !exp.After(now) {
				delete(m.invalidQuarantine, k)
				continue
			}
			if oldestKey == "" || exp.Before(oldestTime) {
				oldestKey = k
				oldestTime = exp
			}
		}
		if len(m.invalidQuarantine) >= maxQuarantineEntries && oldestKey != "" {
			delete(m.invalidQuarantine, oldestKey)
		}
	}
	m.invalidQuarantine[loanID] = until
}

func validateBorrowGrantResponse(
	expectedLoanID, borrowerID string,
	borrowerEpoch int64,
	expectedPeerID string,
	spec *sentinelv1.PolicySpec,
	routeID string,
	winStart, winEnd, now time.Time,
	requestedAmt int64,
	grant *sentinelv1.LoanGrant,
) (bool, string) {
	if grant == nil {
		return false, "NIL_GRANT"
	}
	if grant.LoanId == "" || grant.LoanId != expectedLoanID {
		return false, "LOAN_ID_MISMATCH"
	}
	if grant.BorrowerNodeId == "" || grant.BorrowerNodeId != borrowerID {
		return false, "BORROWER_NODE_MISMATCH"
	}
	if grant.BorrowerEpoch < 1 || grant.BorrowerEpoch != borrowerEpoch {
		return false, "BORROWER_EPOCH_MISMATCH"
	}
	if grant.LenderNodeId == "" || grant.LenderNodeId != expectedPeerID || grant.LenderNodeId == borrowerID {
		return false, "LENDER_NODE_MISMATCH"
	}
	if spec == nil || grant.TenantId == "" || grant.TenantId != spec.TenantId {
		return false, "TENANT_ID_MISMATCH"
	}
	if grant.RouteId == "" || grant.RouteId != routeID {
		return false, "ROUTE_ID_MISMATCH"
	}
	if grant.PolicyId == "" || grant.PolicyId != spec.PolicyId {
		return false, "POLICY_ID_MISMATCH"
	}
	if grant.PolicyVersion != spec.Version {
		return false, "POLICY_VERSION_MISMATCH"
	}
	if grant.SourceLeaseId == "" {
		return false, "MISSING_SOURCE_LEASE"
	}
	if grant.GrantedAmount <= 0 || grant.GrantedAmount > requestedAmt {
		return false, "INVALID_GRANTED_AMOUNT"
	}
	if grant.WindowStart == nil || !grant.WindowStart.AsTime().Equal(winStart) {
		return false, "WINDOW_START_MISMATCH"
	}
	if grant.WindowEnd == nil || !grant.WindowEnd.AsTime().Equal(winEnd) {
		return false, "WINDOW_END_MISMATCH"
	}
	if grant.ExpiresAt == nil || !grant.ExpiresAt.AsTime().After(now) || grant.ExpiresAt.AsTime().After(winEnd) {
		return false, "INVALID_GRANT_EXPIRY"
	}
	return true, ""
}

func shouldSafelyReturnRejectedGrant(
	res tokenbucket.ApplyBorrowedLoanResult,
	grant *sentinelv1.LoanGrant,
	borrowerID string,
	borrowerEpoch int64,
) bool {
	if grant == nil || !res.TerminalRecorded || res.AcceptedBefore || res.Consumed > 0 {
		return false
	}
	if res.Status != tokenbucket.ApplyLoanStatusInvalid {
		return false
	}
	if grant.BorrowerNodeId != borrowerID || grant.BorrowerEpoch != borrowerEpoch {
		return false
	}
	switch res.Reason {
	case "TOMBSTONE_CAPACITY_EXCEEDED", "SHARD_CAPACITY_EXCEEDED", "BORROWER_EPOCH_MISMATCH", "BORROWER_NODE_MISMATCH":
		return false
	default:
		return true
	}
}

func (m *LoanManager) peerClient(ctx context.Context, addr string) (sentinelv1.PeerLoanServiceClient, error) {
	return m.peerClientForPeer(ctx, addr, "")
}

func (m *LoanManager) peerClientForPeer(ctx context.Context, addr, expectedPeerID string) (sentinelv1.PeerLoanServiceClient, error) {
	connKey := addr
	if expectedPeerID != "" {
		connKey = expectedPeerID + "@" + addr
	}
	m.mu.Lock()
	if cc, ok := m.conns[connKey]; ok {
		m.mu.Unlock()
		return sentinelv1.NewPeerLoanServiceClient(cc), nil
	}
	m.mu.Unlock()

	var cc *grpc.ClientConn
	var err error
	if m.cfg.Dialer != nil {
		cc, err = m.cfg.Dialer(ctx, addr)
	} else {
		var creds credentials.TransportCredentials
		if m.cfg.TLSEnabled {
			tlsCfg, tlsErr := buildClientMTLS(m.cfg.CertPath, m.cfg.KeyPath, m.cfg.TrustCAPath, expectedPeerID)
			if tlsErr != nil {
				return nil, tlsErr
			}
			creds = credentials.NewTLS(tlsCfg)
		} else {
			creds = insecure.NewCredentials()
		}
		cc, err = grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	}
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	if existing, ok := m.conns[connKey]; ok {
		m.mu.Unlock()
		_ = cc.Close()
		return sentinelv1.NewPeerLoanServiceClient(existing), nil
	}
	m.conns[connKey] = cc
	m.mu.Unlock()
	return sentinelv1.NewPeerLoanServiceClient(cc), nil
}

func (m *LoanManager) withPeerMetadata(ctx context.Context) context.Context {
	pairs := []string{PeerIDHeader, m.cfg.GatewayID}
	if m.cfg.SharedSecret != "" {
		pairs = append(pairs, PeerSecretHeader, m.cfg.SharedSecret)
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...)
}

func buildServerMTLS(certPath, keyPath, caPath string) (*tls.Config, error) {
	if err := ValidatePrivateKeyFile(keyPath); err != nil {
		return nil, fmt.Errorf("insecure peer server private key: %w", err)
	}
	if _, err := tls.LoadX509KeyPair(certPath, keyPath); err != nil {
		return nil, fmt.Errorf("load peer server keypair: %w", err)
	}
	caBytes, err := os.ReadFile(caPath)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("invalid CA PEM at %s", caPath)
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  pool,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			if err := ValidatePrivateKeyFile(keyPath); err != nil {
				return nil, err
			}
			cert, err := tls.LoadX509KeyPair(certPath, keyPath)
			return &cert, err
		},
	}, nil
}

func buildClientMTLS(certPath, keyPath, caPath, expectedPeerID string) (*tls.Config, error) {
	if err := ValidatePrivateKeyFile(keyPath); err != nil {
		return nil, fmt.Errorf("insecure peer client private key: %w", err)
	}
	if _, err := tls.LoadX509KeyPair(certPath, keyPath); err != nil {
		return nil, fmt.Errorf("load peer client keypair: %w", err)
	}
	caBytes, err := os.ReadFile(caPath)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("invalid CA PEM at %s", caPath)
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			if err := ValidatePrivateKeyFile(keyPath); err != nil {
				return nil, err
			}
			cert, err := tls.LoadX509KeyPair(certPath, keyPath)
			return &cert, err
		},
		VerifyConnection: func(cs tls.ConnectionState) error {
			if expectedPeerID == "" {
				return nil
			}
			if len(cs.VerifiedChains) == 0 || len(cs.VerifiedChains[0]) == 0 {
				return errors.New("server presented no verified certificate chain")
			}
			gotID := extractCertGatewayID(cs.VerifiedChains[0][0])
			if gotID != expectedPeerID {
				return fmt.Errorf("peer certificate identity mismatch: expected %q, got %q", expectedPeerID, gotID)
			}
			return nil
		},
	}, nil
}

func extractCertGatewayID(cert *x509.Certificate) string {
	if cert == nil {
		return ""
	}
	for _, uri := range cert.URIs {
		if uri != nil && strings.HasPrefix(uri.String(), spiffeGWPrefix) {
			return strings.TrimPrefix(uri.String(), spiffeGWPrefix)
		}
	}
	return strings.TrimSpace(cert.Subject.CommonName)
}

func newLoanID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
