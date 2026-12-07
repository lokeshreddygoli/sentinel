package control

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/gossip"
	"github.com/sentinel-platform/sentinel/tollgate/sidecar/policy"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Config configures the Tollgate -> Arbiter gRPC control-plane client.
type Config struct {
	ArbiterAddr          string
	GatewayID            string
	NodeEpoch            int64
	AdvertiseAddr        string
	PeerRPCAddr          string
	Version              string
	DefaultChunkSize     int64
	MaxPolicyStaleness   time.Duration
	AllowInsecureDevAuth bool
	SharedSecret         string
	TLSEnabled           bool
	CertPath             string
	KeyPath              string
	TrustCAPath          string
	DisablePrewarm       bool
}

type leaseTrigger struct {
	key        tokenbucket.BucketKey
	routeID    string
	policySpec *sentinelv1.PolicySpec
}

type pendingAcquireKey struct {
	key           tokenbucket.BucketKey
	policyVersion int64
	windowStart   int64
}

type pendingRenewKey struct {
	leaseID             string
	consumedSoFar       int64
	standbyConsumed     int64
	additionalRequested int64
}

type exhaustedState struct {
	until         time.Time
	policyVersion int64
}

// Client owns the authenticated gRPC connection to Arbiter, policy stream synchronization, stable
// idempotent lease acquisition/renewal, and usage batch forwarding.
type Client struct {
	cfg         Config
	conn        *grpc.ClientConn
	policyRPC   sentinelv1.PolicyDistributionServiceClient
	leaseRPC    sentinelv1.LeaseServiceClient
	usageRPC    sentinelv1.UsageIngestionServiceClient
	policyCache *policy.Cache
	engine      *tokenbucket.Engine
	logger      *slog.Logger

	triggerCh      chan leaseTrigger
	mu             sync.Mutex
	inFlight       map[tokenbucket.BucketKey]bool
	exhaustedUntil map[tokenbucket.BucketKey]exhaustedState
	pendingAcqKeys map[pendingAcquireKey]string
	pendingRenKeys map[pendingRenewKey]string
	seqCounter     int64
}

// Dial connects to Arbiter's gRPC endpoint using mTLS or explicit dev shared-secret credentials.
func Dial(cfg Config, policyCache *policy.Cache, engine *tokenbucket.Engine, logger *slog.Logger) (*Client, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.DefaultChunkSize <= 0 {
		cfg.DefaultChunkSize = 100
	}
	if cfg.NodeEpoch <= 0 {
		cfg.NodeEpoch = time.Now().UnixMilli()
	}
	if !cfg.TLSEnabled && !cfg.AllowInsecureDevAuth {
		return nil, errors.New("insecure plaintext gRPC forbidden outside explicit dev mode (enable TLS or AllowInsecureDevAuth)")
	}

	var creds credentials.TransportCredentials
	if cfg.TLSEnabled {
		tlsCfg, err := buildReloadableMTLSConfig(cfg.CertPath, cfg.KeyPath, cfg.TrustCAPath)
		if err != nil {
			return nil, fmt.Errorf("load mTLS credentials: %w", err)
		}
		creds = credentials.NewTLS(tlsCfg)
	} else {
		creds = insecure.NewCredentials()
	}

	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithUnaryInterceptor(gatewayMetadataUnaryInterceptor(cfg.GatewayID, cfg.SharedSecret)),
		grpc.WithStreamInterceptor(gatewayMetadataStreamInterceptor(cfg.GatewayID, cfg.SharedSecret)),
	}
	conn, err := grpc.NewClient(cfg.ArbiterAddr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("grpc dial %s: %w", cfg.ArbiterAddr, err)
	}

	return NewClientFromConn(cfg, conn, policyCache, engine, logger), nil
}

// NewClientFromConn builds a Client over an existing gRPC ClientConn (helpful for bufconn tests).
func NewClientFromConn(cfg Config, conn *grpc.ClientConn, policyCache *policy.Cache, engine *tokenbucket.Engine, logger *slog.Logger) *Client {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.DefaultChunkSize <= 0 {
		cfg.DefaultChunkSize = 100
	}
	if cfg.NodeEpoch <= 0 {
		cfg.NodeEpoch = time.Now().UnixMilli()
	}
	c := &Client{
		cfg:            cfg,
		conn:           conn,
		policyRPC:      sentinelv1.NewPolicyDistributionServiceClient(conn),
		leaseRPC:       sentinelv1.NewLeaseServiceClient(conn),
		usageRPC:       sentinelv1.NewUsageIngestionServiceClient(conn),
		policyCache:    policyCache,
		engine:         engine,
		logger:         logger,
		triggerCh:      make(chan leaseTrigger, 512),
		inFlight:       make(map[tokenbucket.BucketKey]bool),
		exhaustedUntil: make(map[tokenbucket.BucketKey]exhaustedState),
		pendingAcqKeys: make(map[pendingAcquireKey]string),
		pendingRenKeys: make(map[pendingRenewKey]string),
	}
	if !cfg.DisablePrewarm {
		policyCache.SetOnPolicyUpsert(func(p *sentinelv1.PolicySpec) {
			c.TriggerEnsureLease(tokenbucket.BucketKey{
				TenantID: p.TenantId,
				PolicyID: p.PolicyId,
				RouteID:  p.RouteId,
			}, p.RouteId, p)
		})
	}
	return c
}

func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func (c *Client) withGatewayMetadata(ctx context.Context) context.Context {
	if c.cfg.GatewayID == "" && c.cfg.SharedSecret == "" {
		return ctx
	}
	pairs := make([]string, 0, 4)
	if c.cfg.GatewayID != "" {
		pairs = append(pairs, "x-sentinel-gateway-id", c.cfg.GatewayID)
	}
	if c.cfg.SharedSecret != "" {
		pairs = append(pairs, "x-sentinel-gateway-secret", c.cfg.SharedSecret)
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...)
}

func gatewayMetadataUnaryInterceptor(gatewayID, secret string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if gatewayID != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "x-sentinel-gateway-id", gatewayID)
		}
		if secret != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "x-sentinel-gateway-secret", secret)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func gatewayMetadataStreamInterceptor(gatewayID, secret string) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if gatewayID != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "x-sentinel-gateway-id", gatewayID)
		}
		if secret != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "x-sentinel-gateway-secret", secret)
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
}

func (c *Client) ReportUsageBatch(ctx context.Context, req *sentinelv1.ReportUsageBatchRequest) (*sentinelv1.ReportUsageBatchResponse, error) {
	return c.usageRPC.ReportUsageBatch(c.withGatewayMetadata(ctx), req)
}

// RegisterGateway announces this node's epoch to Arbiter, fencing any prior-epoch leases.
func (c *Client) RegisterGateway(ctx context.Context) error {
	callCtx, cancel := context.WithTimeout(c.withGatewayMetadata(ctx), 5*time.Second)
	defer cancel()
	_, err := c.leaseRPC.RegisterGateway(callCtx, &sentinelv1.RegisterGatewayRequest{
		GatewayId:     c.cfg.GatewayID,
		NodeEpoch:     c.cfg.NodeEpoch,
		AdvertiseAddr: c.cfg.AdvertiseAddr,
		PeerRpcAddr:   c.cfg.PeerRPCAddr,
		Version:       c.cfg.Version,
	})
	return err
}

// SyncInitialSnapshot pulls the full policy snapshot during startup, gap recovery, or staleness recovery.
func (c *Client) SyncInitialSnapshot(ctx context.Context) error {
	callCtx, cancel := context.WithTimeout(c.withGatewayMetadata(ctx), 5*time.Second)
	defer cancel()
	resp, err := c.policyRPC.GetPolicySnapshot(callCtx, &sentinelv1.GetPolicySnapshotRequest{
		GatewayId: c.cfg.GatewayID,
		NodeEpoch: c.cfg.NodeEpoch,
	})
	if err != nil {
		return err
	}
	if resp.GetSnapshot() != nil {
		c.policyCache.ForceApplySnapshot(resp.GetSnapshot(), time.Now().UTC())
		c.engine.SetArbiterDegraded(false)
	}
	return nil
}

// Start runs background policy streaming and async lease acquisition/renewal loops until ctx is cancelled.
func (c *Client) Start(ctx context.Context) {
	go c.runPolicyStreamLoop(ctx)
	go c.runLeaseWorkerLoop(ctx)
}

// TriggerEnsureLease queues a non-blocking background lease acquisition or renewal request.
func (c *Client) TriggerEnsureLease(key tokenbucket.BucketKey, routeID string, spec *sentinelv1.PolicySpec) {
	if spec == nil || !spec.Enabled {
		return
	}
	select {
	case c.triggerCh <- leaseTrigger{key: key, routeID: routeID, policySpec: spec}:
	default:
	}
}

func (c *Client) stableAcquireIdemKey(key tokenbucket.BucketKey, policyVersion int64, windowStart int64) string {
	k := pendingAcquireKey{key: key, policyVersion: policyVersion, windowStart: windowStart}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.pendingAcqKeys[k]; ok {
		return existing
	}
	c.seqCounter++
	idem := fmt.Sprintf("acq:%s:%d:%s:%d:%d", c.cfg.GatewayID, c.cfg.NodeEpoch, key.PolicyID, windowStart, c.seqCounter)
	c.pendingAcqKeys[k] = idem
	return idem
}

func (c *Client) clearAcquireIdemKey(key tokenbucket.BucketKey, policyVersion int64, windowStart int64) {
	c.mu.Lock()
	delete(c.pendingAcqKeys, pendingAcquireKey{key: key, policyVersion: policyVersion, windowStart: windowStart})
	c.mu.Unlock()
}

func (c *Client) stableRenewIdemKey(leaseID string, consumed, standby, additional int64) string {
	k := pendingRenewKey{
		leaseID:             leaseID,
		consumedSoFar:       consumed,
		standbyConsumed:     standby,
		additionalRequested: additional,
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.pendingRenKeys[k]; ok {
		return existing
	}
	c.seqCounter++
	idem := fmt.Sprintf("ren:%s:%d:%d", leaseID, consumed+standby, c.seqCounter)
	c.pendingRenKeys[k] = idem
	return idem
}

func (c *Client) clearRenewIdemKey(leaseID string, consumed, standby, additional int64) {
	c.mu.Lock()
	delete(c.pendingRenKeys, pendingRenewKey{
		leaseID:             leaseID,
		consumedSoFar:       consumed,
		standbyConsumed:     standby,
		additionalRequested: additional,
	})
	c.mu.Unlock()
}

// EnsureLeaseSync performs immediate lease acquisition or renewal using stable idempotency keys
// across transient retries.
func (c *Client) EnsureLeaseSync(ctx context.Context, key tokenbucket.BucketKey, routeID string, spec *sentinelv1.PolicySpec) error {
	if spec == nil || !spec.Enabled || spec.QuotaLimit <= 0 {
		return nil
	}
	now := time.Now().UTC()
	if c.policyCache != nil {
		if latest, ok := c.policyCache.ResolvePolicy(key.TenantID, routeID, now); ok && latest.PolicyId == spec.PolicyId {
			if latest.Version > spec.Version {
				spec = latest
			} else if latest.Version < spec.Version {
				return nil
			}
		} else if spec.EffectiveFrom != nil && spec.EffectiveFrom.AsTime().After(now) {
			return nil
		}
	}

	c.mu.Lock()
	if ex, ok := c.exhaustedUntil[key]; ok {
		if now.Before(ex.until) && spec.Version <= ex.policyVersion {
			c.mu.Unlock()
			return nil
		}
		delete(c.exhaustedUntil, key)
	}
	if c.inFlight[key] {
		c.mu.Unlock()
		return nil
	}
	c.inFlight[key] = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.inFlight, key)
		c.mu.Unlock()
	}()

	cfg := policy.ToRateConfig(spec)
	snap, hasLease := c.engine.GetLeaseSnapshot(key)

	if hasLease && !snap.Closed && snap.PolicyVersion == spec.Version && now.Before(snap.WindowEnd) && now.Before(snap.ExpiresAt) {
		desiredExtra := c.desiredChunk(spec.QuotaLimit)
		if snap.RegularRemaining(now) > desiredExtra/4 && now.Before(snap.ExpiresAt.Add(-6*time.Second)) {
			return nil
		}
		idem := c.stableRenewIdemKey(snap.LeaseID, snap.Consumed, snap.StandbyConsumed, desiredExtra)
		callCtx, cancel := context.WithTimeout(c.withGatewayMetadata(ctx), 5*time.Second)
		resp, err := c.leaseRPC.RenewLease(callCtx, &sentinelv1.RenewLeaseRequest{
			LeaseId:             snap.LeaseID,
			GatewayId:           c.cfg.GatewayID,
			NodeEpoch:           c.cfg.NodeEpoch,
			FencingToken:        snap.FencingToken,
			ConsumedSoFar:       snap.Consumed,
			RegularConsumed:     snap.Consumed,
			StandbyConsumed:     snap.StandbyConsumed,
			UncertainLoaned:     snap.LoanedOut,
			AdditionalRequested: desiredExtra,
			IdempotencyKey:      idem,
		})
		cancel()
		if err != nil {
			c.engine.SetArbiterDegraded(true)
			return err
		}
		c.engine.SetArbiterDegraded(false)
		c.clearRenewIdemKey(snap.LeaseID, snap.Consumed, snap.StandbyConsumed, desiredExtra)

		if resp.GetRenewed() && resp.GetLease() != nil {
			c.engine.UpsertLease(key, cfg, protoToLeaseState(resp.GetLease()))
			return nil
		}
		if resp.GetExhausted() && !resp.GetFenced() {
			c.recordExhausted(key, spec.Version, resp.GetRetryAfterMs(), snap.WindowEnd, now)
			return nil
		}
		// Fenced or policy version changed -> release stale active lease so unused capacity returns
		// to Arbiter before syncing to the newer policy version.
		if resp.GetRejectionReason() == "POLICY_VERSION_CHANGED" && resp.GetCurrentPolicyVersion() > spec.Version {
			if rel, ok := c.engine.CloseLeaseForRelease(key, snap.LeaseID); ok {
				totalRegularAndLoaned := rel.RegularConsumed + rel.LoanedConsumed
				relCtx, relCancel := context.WithTimeout(c.withGatewayMetadata(ctx), 3*time.Second)
				_, _ = c.leaseRPC.ReleaseLease(relCtx, &sentinelv1.ReleaseLeaseRequest{
					LeaseId:         rel.LeaseID,
					GatewayId:       c.cfg.GatewayID,
					NodeEpoch:       c.cfg.NodeEpoch,
					FencingToken:    rel.FencingToken,
					FinalConsumed:   totalRegularAndLoaned,
					RegularConsumed: totalRegularAndLoaned,
					StandbyConsumed: rel.StandbyConsumed,
					UncertainLoaned: rel.UncertainLoaned,
					IdempotencyKey:  fmt.Sprintf("rel-ver:%s", rel.LeaseID),
				})
				relCancel()
			}
			_ = c.SyncInitialSnapshot(ctx)
			return nil
		}
	}

	winSec := spec.QuotaWindowSeconds
	if winSec < 1 {
		winSec = 60
	}
	winStartSec := (now.Unix() / winSec) * winSec
	idem := c.stableAcquireIdemKey(key, spec.Version, winStartSec)
	requested := c.desiredChunk(spec.QuotaLimit)

	callCtx, cancel := context.WithTimeout(c.withGatewayMetadata(ctx), 5*time.Second)
	resp, err := c.leaseRPC.AcquireLease(callCtx, &sentinelv1.AcquireLeaseRequest{
		GatewayId:       c.cfg.GatewayID,
		NodeEpoch:       c.cfg.NodeEpoch,
		TenantId:        spec.TenantId,
		RouteId:         routeID,
		PolicyId:        spec.PolicyId,
		PolicyVersion:   spec.Version,
		RequestedAmount: requested,
		IdempotencyKey:  idem,
	})
	cancel()
	if err != nil {
		c.engine.SetArbiterDegraded(true)
		return err
	}
	c.engine.SetArbiterDegraded(false)
	c.clearAcquireIdemKey(key, spec.Version, winStartSec)

	if resp.GetGranted() && resp.GetLease() != nil {
		c.engine.UpsertLease(key, cfg, protoToLeaseState(resp.GetLease()))
		return nil
	}
	if resp.GetRejectionReason() == "POLICY_VERSION_MISMATCH" {
		_ = c.SyncInitialSnapshot(ctx)
		return nil
	}
	if resp.GetExhausted() {
		winEnd := time.Unix(winStartSec+winSec, 0).UTC()
		c.recordExhausted(key, spec.Version, resp.GetRetryAfterMs(), winEnd, now)
	}
	return nil
}

func (c *Client) recordExhausted(key tokenbucket.BucketKey, version int64, retryAfterMs int64, windowEnd, now time.Time) {
	wait := time.Duration(retryAfterMs) * time.Millisecond
	if wait <= 0 || wait > 5*time.Second {
		wait = 2 * time.Second
	}
	until := now.Add(wait)
	if windowEnd.After(now) && windowEnd.Before(until) {
		until = windowEnd
	}
	c.mu.Lock()
	c.exhaustedUntil[key] = exhaustedState{until: until, policyVersion: version}
	c.mu.Unlock()
}

func (c *Client) desiredChunk(quotaLimit int64) int64 {
	if quotaLimit <= 0 {
		return 0
	}
	chunk := c.cfg.DefaultChunkSize
	if scaled := quotaLimit / 50; scaled > chunk {
		chunk = scaled
		if chunk > 2000 {
			chunk = 2000
		}
	}
	if chunk < quotaLimit {
		return chunk
	}
	return quotaLimit
}

func (c *Client) runLeaseWorkerLoop(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case trig := <-c.triggerCh:
			if err := c.EnsureLeaseSync(ctx, trig.key, trig.routeID, trig.policySpec); err != nil {
				c.logger.Debug("async lease ensure failed", "error", err)
			}
		case <-ticker.C:
			c.ensureTickerOrStartupLeases(ctx)
		}
	}
}

func (c *Client) ensureTickerOrStartupLeases(ctx context.Context) {
	for _, p := range c.policyCache.ActivePolicies() {
		key := tokenbucket.BucketKey{
			TenantID: p.TenantId,
			PolicyID: p.PolicyId,
			RouteID:  p.RouteId,
		}
		if c.cfg.DisablePrewarm {
			// When proactive prewarming is disabled (e.g. sidecar), only renew
			// leases already acquired on-demand for active traffic.
			if _, hasLease := c.engine.GetLeaseSnapshot(key); !hasLease {
				continue
			}
		}
		if err := c.EnsureLeaseSync(ctx, key, p.RouteId, p); err != nil {
			c.logger.Debug("periodic lease refresh failed", "policyId", p.PolicyId, "error", err)
		}
	}
}

func (c *Client) runPolicyStreamLoop(ctx context.Context) {
	backoff := 250 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		if err := c.RegisterGateway(ctx); err != nil {
			c.engine.SetArbiterDegraded(true)
			c.logger.Warn("arbiter register gateway failed", "error", err)
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		if err := c.SyncInitialSnapshot(ctx); err != nil {
			c.engine.SetArbiterDegraded(true)
			c.logger.Warn("arbiter initial policy snapshot failed", "error", err)
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}

		c.ensureTickerOrStartupLeases(ctx)

		streamCtx := c.withGatewayMetadata(ctx)
		stream, err := c.policyRPC.StreamPolicies(streamCtx, &sentinelv1.StreamPoliciesRequest{
			GatewayId:           c.cfg.GatewayID,
			NodeEpoch:           c.cfg.NodeEpoch,
			LastAppliedSequence: c.policyCache.LastSequence(),
		})
		if err != nil {
			c.engine.SetArbiterDegraded(true)
			c.logger.Warn("arbiter stream policies connect failed", "error", err)
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}

		backoff = 250 * time.Millisecond
		c.engine.SetArbiterDegraded(false)
		for {
			msg, recvErr := stream.Recv()
			if recvErr != nil {
				c.engine.SetArbiterDegraded(true)
				if ctx.Err() == nil {
					c.logger.Warn("arbiter policy stream disconnected", "error", recvErr)
				}
				break
			}
			res := c.policyCache.ApplyStreamResponse(msg, time.Now().UTC())
			if res.GapDetected {
				c.logger.Warn("policy sequence gap detected; triggering snapshot recovery", "seq", res.AppliedSequence)
				_ = c.SyncInitialSnapshot(ctx)
			}
			if res.AppliedSequence > 0 && msg.GetHeartbeat() == nil && !res.StaleIgnored {
				ackCtx, cancel := context.WithTimeout(c.withGatewayMetadata(ctx), 2*time.Second)
				_, _ = c.policyRPC.AckPolicyEvent(ackCtx, &sentinelv1.AckPolicyEventRequest{
					GatewayId:       c.cfg.GatewayID,
					NodeEpoch:       c.cfg.NodeEpoch,
					AppliedSequence: res.AppliedSequence,
					AppliedAt:       timestamppb.Now(),
				})
				cancel()
			}
		}

		if !sleepCtx(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
	}
}

// ReleaseAllActiveLeases freezes local leases and releases only provably unused capacity,
// accounting for regular, standby, settled-loan, and uncertain-loan consumption.
func (c *Client) ReleaseAllActiveLeases(ctx context.Context) {
	for _, p := range c.policyCache.ActivePolicies() {
		key := tokenbucket.BucketKey{TenantID: p.TenantId, PolicyID: p.PolicyId, RouteID: p.RouteId}
		snap, ok := c.engine.GetLeaseSnapshot(key)
		if !ok || snap.Closed {
			continue
		}
		rel, ok := c.engine.CloseLeaseForRelease(key, snap.LeaseID)
		if !ok {
			continue
		}
		totalRegularAndLoaned := rel.RegularConsumed + rel.LoanedConsumed
		callCtx, cancel := context.WithTimeout(c.withGatewayMetadata(ctx), 3*time.Second)
		_, _ = c.leaseRPC.ReleaseLease(callCtx, &sentinelv1.ReleaseLeaseRequest{
			LeaseId:         rel.LeaseID,
			GatewayId:       c.cfg.GatewayID,
			NodeEpoch:       c.cfg.NodeEpoch,
			FencingToken:    rel.FencingToken,
			FinalConsumed:   totalRegularAndLoaned,
			RegularConsumed: totalRegularAndLoaned,
			StandbyConsumed: rel.StandbyConsumed,
			UncertainLoaned: rel.UncertainLoaned,
			IdempotencyKey:  fmt.Sprintf("rel:%s", rel.LeaseID),
		})
		cancel()
	}
}

func protoToLeaseState(l *sentinelv1.QuotaLease) tokenbucket.LeaseState {
	mode := tokenbucket.ModeStrict
	switch l.EnforcementMode {
	case sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5:
		mode = tokenbucket.ModeBounded5
	case sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_20:
		mode = tokenbucket.ModeBounded20
	}
	return tokenbucket.LeaseState{
		LeaseID:          l.LeaseId,
		PolicyID:         l.PolicyId,
		PolicyVersion:    l.PolicyVersion,
		FencingToken:     l.FencingToken,
		WindowStart:      l.WindowStart.AsTime(),
		WindowEnd:        l.WindowEnd.AsTime(),
		ExpiresAt:        l.ExpiresAt.AsTime(),
		Allocated:        l.AllocatedAmount,
		StandbyAllocated: l.StandbyAllowance,
		EnforcementMode:  mode,
	}
}

// buildReloadableMTLSConfig uses GetClientCertificate so rotated client certs take effect without restart.
func buildReloadableMTLSConfig(certPath, keyPath, caPath string) (*tls.Config, error) {
	if err := gossip.ValidatePrivateKeyFile(keyPath); err != nil {
		return nil, fmt.Errorf("insecure control client private key: %w", err)
	}
	if _, err := tls.LoadX509KeyPair(certPath, keyPath); err != nil {
		return nil, err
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
			if err := gossip.ValidatePrivateKeyFile(keyPath); err != nil {
				return nil, err
			}
			cert, err := tls.LoadX509KeyPair(certPath, keyPath)
			if err != nil {
				return nil, err
			}
			return &cert, nil
		},
	}, nil
}

func nextBackoff(cur time.Duration) time.Duration {
	next := cur * 2
	if next > 10*time.Second {
		return 10 * time.Second
	}
	return next
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
