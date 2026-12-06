package gossip

// NewStaticTestMembership creates an in-memory Membership populated with peer addresses for deterministic tests.
func NewStaticTestMembership(selfID string, peers ...PeerMeta) *Membership {
	m := &Membership{
		cfg:   MembershipConfig{GatewayID: selfID},
		peers: make(map[string]PeerMeta, len(peers)),
	}
	for _, p := range peers {
		m.peers[p.GatewayID] = p
	}
	return m
}
