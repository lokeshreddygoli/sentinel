package gossip

import (
	"context"
	"log/slog"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
)

type borrowTrigger struct {
	key  tokenbucket.BucketKey
	spec *sentinelv1.PolicySpec
}

// Manager coordinates SWIM membership, inbound/outbound peer quota loans, and reconciliation.
type Manager struct {
	Membership *Membership
	Loans      *LoanManager
	borrowCh   chan borrowTrigger
	logger     *slog.Logger
}

// Config configures a Tollgate node's SWIM gossip mesh + peer loan server.
type Config struct {
	GatewayID            string
	NodeEpoch            int64
	GossipBindAddr       string
	GossipBindPort       int
	GossipAdvertiseAddr  string
	GossipAdvertisePort  int
	GossipSeeds          []string
	GossipSecret         string
	Fanout               int
	PeerRPCListenAddr    string
	PeerRPCAdvertiseAddr string
	LoanTTL              time.Duration
	ExpiryGrace          time.Duration
	DefaultBorrowAmount  int64
	AllowInsecureDevAuth bool
	SharedSecret         string
	TLSEnabled           bool
	CertPath             string
	KeyPath              string
	TrustCAPath          string
	Logger               *slog.Logger
}

// Start launches the peer loan gRPC server and SWIM gossip membership node.
func Start(cfg Config, engine *tokenbucket.Engine) (*Manager, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	loans := NewLoanManager(PeerLoanConfig{
		GatewayID:            cfg.GatewayID,
		NodeEpoch:            cfg.NodeEpoch,
		PeerRPCAddr:          cfg.PeerRPCAdvertiseAddr,
		LoanTTL:              cfg.LoanTTL,
		ExpiryGrace:          cfg.ExpiryGrace,
		DefaultBorrowAmount:  cfg.DefaultBorrowAmount,
		AllowInsecureDevAuth: cfg.AllowInsecureDevAuth,
		SharedSecret:         cfg.SharedSecret,
		TLSEnabled:           cfg.TLSEnabled,
		CertPath:             cfg.CertPath,
		KeyPath:              cfg.KeyPath,
		TrustCAPath:          cfg.TrustCAPath,
	}, engine, nil, cfg.Logger)

	boundAddr, err := loans.StartServer(cfg.PeerRPCListenAddr)
	if err != nil {
		return nil, err
	}
	peerAdvertise := cfg.PeerRPCAdvertiseAddr
	if peerAdvertise == "" {
		peerAdvertise = boundAddr
	}
	loans.cfg.PeerRPCAddr = peerAdvertise

	mem, err := StartMembership(MembershipConfig{
		GatewayID:     cfg.GatewayID,
		NodeEpoch:     cfg.NodeEpoch,
		BindAddr:      cfg.GossipBindAddr,
		BindPort:      cfg.GossipBindPort,
		AdvertiseAddr: cfg.GossipAdvertiseAddr,
		AdvertisePort: cfg.GossipAdvertisePort,
		PeerRPCAddr:   peerAdvertise,
		Seeds:         cfg.GossipSeeds,
		GossipSecret:  cfg.GossipSecret,
		Fanout:        cfg.Fanout,
		Logger:        cfg.Logger,
	})
	if err != nil {
		loans.Stop()
		return nil, err
	}
	loans.membership = mem

	return &Manager{
		Membership: mem,
		Loans:      loans,
		borrowCh:   make(chan borrowTrigger, 256),
		logger:     cfg.Logger,
	}, nil
}

// Run starts background borrow request processing and loan reconciliation loops until ctx ends.
func (m *Manager) Run(ctx context.Context) {
	go m.Loans.RunReconciler(ctx)
	if len(m.Membership.cfg.Seeds) > 0 {
		go func() {
			ticker := time.NewTicker(2 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if len(m.Membership.AlivePeers()) == 0 {
						_, _ = m.Membership.Join(m.Membership.cfg.Seeds)
					}
				}
			}
		}()
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case trig := <-m.borrowCh:
				_ = m.Loans.TryBorrow(ctx, trig.key, trig.spec)
			}
		}
	}()
}

// TriggerBorrow queues a non-blocking background peer loan attempt (never on hot path).
func (m *Manager) TriggerBorrow(key tokenbucket.BucketKey, spec *sentinelv1.PolicySpec) {
	if m == nil || spec == nil || !spec.Enabled {
		return
	}
	select {
	case m.borrowCh <- borrowTrigger{key: key, spec: spec}:
	default:
	}
}

func (m *Manager) Shutdown(ctx context.Context) {
	if m == nil {
		return
	}
	m.Loans.ReconcileOnce(ctx)
	_ = m.Membership.Leave(2 * time.Second)
	m.Loans.Stop()
}
