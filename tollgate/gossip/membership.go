package gossip

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/hashicorp/memberlist"
)

// PeerMeta is broadcast over SWIM gossip as advisory node discovery metadata.
// Membership metadata is NEVER treated as proof of quota ownership.
type PeerMeta struct {
	GatewayID   string `json:"gatewayId"`
	NodeEpoch   int64  `json:"nodeEpoch"`
	PeerRPCAddr string `json:"peerRpcAddr"`
}

// MembershipConfig configures SWIM cluster membership via hashicorp/memberlist.
type MembershipConfig struct {
	GatewayID     string
	NodeEpoch     int64
	BindAddr      string
	BindPort      int
	AdvertiseAddr string
	AdvertisePort int
	PeerRPCAddr   string
	Seeds         []string
	GossipSecret  string // Used to derive AES-256 SWIM packet encryption/authentication key.
	Fanout        int
	ProbeInterval time.Duration
	SuspicionMult int
	Logger        *slog.Logger
}

// Membership wraps hashicorp/memberlist with advisory peer metadata tracking.
type Membership struct {
	cfg    MembershipConfig
	list   *memberlist.Memberlist
	mu     sync.RWMutex
	peers  map[string]PeerMeta
	logger *slog.Logger
}

type swimDelegate struct {
	metaBytes []byte
	onUpdate  func(node *memberlist.Node)
	onLeave   func(node *memberlist.Node)
}

func (d *swimDelegate) NodeMeta(limit int) []byte {
	if len(d.metaBytes) <= limit {
		return d.metaBytes
	}
	return nil
}
func (d *swimDelegate) NotifyMsg([]byte)                           {}
func (d *swimDelegate) GetBroadcasts(overhead, limit int) [][]byte { return nil }
func (d *swimDelegate) LocalState(join bool) []byte                { return nil }
func (d *swimDelegate) MergeRemoteState(buf []byte, join bool)     {}

func (d *swimDelegate) NotifyJoin(n *memberlist.Node)   { d.onUpdate(n) }
func (d *swimDelegate) NotifyLeave(n *memberlist.Node)  { d.onLeave(n) }
func (d *swimDelegate) NotifyUpdate(n *memberlist.Node) { d.onUpdate(n) }

// StartMembership creates and joins a SWIM gossip memberlist cluster.
func StartMembership(cfg MembershipConfig) (*Membership, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.BindAddr == "" {
		cfg.BindAddr = "0.0.0.0"
	}
	if cfg.Fanout <= 0 {
		cfg.Fanout = 3
	}
	if cfg.ProbeInterval <= 0 {
		cfg.ProbeInterval = 500 * time.Millisecond
	}
	if cfg.SuspicionMult <= 0 {
		cfg.SuspicionMult = 3
	}

	m := &Membership{
		cfg:    cfg,
		peers:  make(map[string]PeerMeta),
		logger: cfg.Logger,
	}

	meta := PeerMeta{
		GatewayID:   cfg.GatewayID,
		NodeEpoch:   cfg.NodeEpoch,
		PeerRPCAddr: cfg.PeerRPCAddr,
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}

	del := &swimDelegate{
		metaBytes: metaBytes,
		onUpdate: func(n *memberlist.Node) {
			var pm PeerMeta
			if len(n.Meta) > 0 && json.Unmarshal(n.Meta, &pm) == nil && pm.GatewayID != "" {
				m.mu.Lock()
				if cur, ok := m.peers[pm.GatewayID]; !ok || pm.NodeEpoch >= cur.NodeEpoch {
					m.peers[pm.GatewayID] = pm
				}
				m.mu.Unlock()
			}
		},
		onLeave: func(n *memberlist.Node) {
			var pm PeerMeta
			if len(n.Meta) > 0 && json.Unmarshal(n.Meta, &pm) == nil && pm.GatewayID != "" {
				m.mu.Lock()
				if cur, ok := m.peers[pm.GatewayID]; ok && cur.NodeEpoch <= pm.NodeEpoch {
					delete(m.peers, pm.GatewayID)
				}
				m.mu.Unlock()
			} else {
				m.mu.Lock()
				delete(m.peers, n.Name)
				m.mu.Unlock()
			}
		},
	}

	mlCfg := memberlist.DefaultLANConfig()
	mlCfg.Name = cfg.GatewayID
	mlCfg.BindAddr = cfg.BindAddr
	mlCfg.BindPort = cfg.BindPort
	if cfg.AdvertiseAddr != "" {
		host, portStr, splitErr := net.SplitHostPort(cfg.AdvertiseAddr)
		if splitErr == nil {
			resolved, rErr := resolveAdvertiseIP(host)
			if rErr != nil {
				return nil, rErr
			}
			mlCfg.AdvertiseAddr = resolved
			if p, err := strconv.Atoi(portStr); err == nil && p > 0 {
				mlCfg.AdvertisePort = p
			}
		} else {
			resolved, rErr := resolveAdvertiseIP(cfg.AdvertiseAddr)
			if rErr != nil {
				return nil, rErr
			}
			mlCfg.AdvertiseAddr = resolved
		}
	}
	if cfg.AdvertisePort > 0 {
		mlCfg.AdvertisePort = cfg.AdvertisePort
	}
	mlCfg.GossipNodes = cfg.Fanout
	mlCfg.ProbeInterval = cfg.ProbeInterval
	mlCfg.SuspicionMult = cfg.SuspicionMult
	mlCfg.Delegate = del
	mlCfg.Events = del
	mlCfg.LogOutput = io.Discard

	if cfg.GossipSecret != "" {
		sum := sha256.Sum256([]byte(cfg.GossipSecret))
		mlCfg.SecretKey = sum[:]
	}

	var list *memberlist.Memberlist
	attempts := 1
	if cfg.BindPort == 0 {
		attempts = 5
	}
	for i := 0; i < attempts; i++ {
		if cfg.BindPort == 0 {
			mlCfg.BindPort = 0
			if cfg.AdvertisePort <= 0 {
				mlCfg.AdvertisePort = 0
			}
		}
		list, err = memberlist.Create(mlCfg)
		if err == nil {
			break
		}
	}
	if err != nil {
		return nil, fmt.Errorf("create memberlist: %w", err)
	}
	m.list = list

	if len(cfg.Seeds) > 0 {
		if _, err := list.Join(cfg.Seeds); err != nil {
			cfg.Logger.Warn("initial swim seed join failed; peer discovery will retry via gossip", "seeds", cfg.Seeds, "error", err)
		}
	}
	return m, nil
}

// Join attempts to join additional SWIM seed addresses.
func (m *Membership) Join(seeds []string) (int, error) {
	if m.list == nil || len(seeds) == 0 {
		return 0, nil
	}
	return m.list.Join(seeds)
}

// LocalPort returns the actual bound SWIM UDP/TCP port (helpful when BindPort=0 in tests).
func (m *Membership) LocalPort() int {
	if m.list == nil {
		return 0
	}
	return int(m.list.LocalNode().Port)
}

// AlivePeers returns known alive remote peers excluding self.
func (m *Membership) AlivePeers() []PeerMeta {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]PeerMeta, 0, len(m.peers))
	for id, p := range m.peers {
		if id == m.cfg.GatewayID || p.PeerRPCAddr == "" {
			continue
		}
		out = append(out, p)
	}
	return out
}

// MemberCount returns the live SWIM member count reported by memberlist.
func (m *Membership) MemberCount() int {
	if m.list == nil {
		return 0
	}
	return m.list.NumMembers()
}

// Leave cleanly leaves the SWIM cluster and shuts down memberlist sockets.
func (m *Membership) Leave(timeout time.Duration) error {
	if m.list == nil {
		return nil
	}
	if timeout > 0 {
		_ = m.list.Leave(timeout)
	}
	return m.list.Shutdown()
}

func resolveAdvertiseIP(host string) (string, error) {
	if ip := net.ParseIP(host); ip != nil {
		return ip.String(), nil
	}
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		ips, err := net.LookupIP(host)
		if err == nil {
			for _, ip := range ips {
				if v4 := ip.To4(); v4 != nil {
					return v4.String(), nil
				}
			}
			if len(ips) > 0 {
				return ips[0].String(), nil
			}
		} else {
			lastErr = err
		}
		if attempt < 4 {
			time.Sleep(150 * time.Millisecond)
		}
	}
	if lastErr != nil {
		return "", fmt.Errorf("resolve advertise address %q: %w", host, lastErr)
	}
	return "", fmt.Errorf("no IP addresses found for advertise host %q", host)
}
