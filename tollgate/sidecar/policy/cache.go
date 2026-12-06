package policy

import (
	"sort"
	"strings"
	"sync"
	"time"

	sentinelv1 "github.com/sentinel-platform/sentinel/tollgate/gen/sentinel/v1"
	"github.com/sentinel-platform/sentinel/tollgate/tokenbucket"
)

// StreamApplyResult reports the outcome of applying a stream message.
type StreamApplyResult struct {
	AppliedSequence int64
	GapDetected     bool
	StaleIgnored    bool
}

// Cache holds the synchronized local view of tenants, routes, policies, and revocations.
// Tombstones prevent deleted routes/policies from being resurrected by stale snapshots or deltas.
type Cache struct {
	mu              sync.RWMutex
	tenants         map[string]*sentinelv1.TenantSummary
	routes          map[string]*sentinelv1.RouteSpec
	policies        map[string]*sentinelv1.PolicySpec
	routesByTenant  map[string][]*sentinelv1.RouteSpec
	policiesByRoute map[string]map[string][]*sentinelv1.PolicySpec
	policiesDefault map[string][]*sentinelv1.PolicySpec
	deletedRoutes   map[string]int64
	deletedPolicies map[string]int64
	revokedJTIs     map[string]time.Time
	revokedClis     map[string]time.Time
	lastSequence    int64
	lastSyncAt      time.Time
	onPolicySync    func(p *sentinelv1.PolicySpec)
}

// NewCache creates an empty thread-safe policy cache.
func NewCache() *Cache {
	return &Cache{
		tenants:         make(map[string]*sentinelv1.TenantSummary),
		routes:          make(map[string]*sentinelv1.RouteSpec),
		policies:        make(map[string]*sentinelv1.PolicySpec),
		routesByTenant:  make(map[string][]*sentinelv1.RouteSpec),
		policiesByRoute: make(map[string]map[string][]*sentinelv1.PolicySpec),
		policiesDefault: make(map[string][]*sentinelv1.PolicySpec),
		deletedRoutes:   make(map[string]int64),
		deletedPolicies: make(map[string]int64),
		revokedJTIs:     make(map[string]time.Time),
		revokedClis:     make(map[string]time.Time),
	}
}

// SetOnPolicyUpsert registers an asynchronous hook invoked outside locks when an active policy
// arrives via snapshot or stream delta.
func (c *Cache) SetOnPolicyUpsert(fn func(p *sentinelv1.PolicySpec)) {
	c.mu.Lock()
	c.onPolicySync = fn
	c.mu.Unlock()
}

// ApplySnapshot replaces cached state using authoritative snapshot data while guarding against
// stale snapshots and tombstone resurrection.
func (c *Cache) ApplySnapshot(snap *sentinelv1.PolicySnapshot, now time.Time) {
	c.applySnapshotInternal(snap, now, false)
}

// ForceApplySnapshot replaces cached state unconditionally during gap/staleness recovery.
func (c *Cache) ForceApplySnapshot(snap *sentinelv1.PolicySnapshot, now time.Time) {
	c.applySnapshotInternal(snap, now, true)
}

func (c *Cache) applySnapshotInternal(snap *sentinelv1.PolicySnapshot, now time.Time, force bool) {
	if snap == nil {
		return
	}
	var hook func(p *sentinelv1.PolicySpec)
	var activePolicies []*sentinelv1.PolicySpec

	c.mu.Lock()
	if !force && c.lastSequence > 0 && snap.SnapshotSequence > 0 && snap.SnapshotSequence < c.lastSequence {
		c.mu.Unlock()
		return
	}

	nextTenants := make(map[string]*sentinelv1.TenantSummary, len(snap.Tenants))
	for _, t := range snap.Tenants {
		if t == nil || t.TenantId == "" {
			continue
		}
		if cur, ok := c.tenants[t.TenantId]; ok && !force && cur.Version > t.Version {
			nextTenants[t.TenantId] = cur
		} else {
			nextTenants[t.TenantId] = t
		}
	}
	c.tenants = nextTenants

	nextRoutes := make(map[string]*sentinelv1.RouteSpec, len(snap.Routes))
	for _, r := range snap.Routes {
		if r == nil || r.RouteId == "" {
			continue
		}
		if delVer, dead := c.deletedRoutes[r.RouteId]; dead && r.Version <= delVer {
			continue
		}
		if cur, ok := c.routes[r.RouteId]; ok && !force && cur.Version > r.Version {
			nextRoutes[r.RouteId] = cur
		} else {
			nextRoutes[r.RouteId] = r
		}
	}
	c.routes = nextRoutes

	nextPolicies := make(map[string]*sentinelv1.PolicySpec, len(snap.Policies))
	for _, p := range snap.Policies {
		if p == nil || p.PolicyId == "" {
			continue
		}
		if delVer, dead := c.deletedPolicies[p.PolicyId]; dead && p.Version <= delVer {
			continue
		}
		var chosen *sentinelv1.PolicySpec
		if cur, ok := c.policies[p.PolicyId]; ok && !force && cur.Version > p.Version {
			chosen = cur
		} else {
			chosen = p
		}
		nextPolicies[p.PolicyId] = chosen
		if chosen.Enabled {
			activePolicies = append(activePolicies, chosen)
		}
	}
	c.policies = nextPolicies

	c.revokedJTIs = make(map[string]time.Time)
	c.revokedClis = make(map[string]time.Time)
	for _, rev := range snap.Revocations {
		c.applyRevocationLocked(rev, now)
	}

	if force || snap.SnapshotSequence > c.lastSequence {
		c.lastSequence = snap.SnapshotSequence
	}
	c.lastSyncAt = now
	c.rebuildIndexesLocked()
	hook = c.onPolicySync
	c.mu.Unlock()

	if hook != nil {
		for _, p := range activePolicies {
			hook(p)
		}
	}
}

// ApplyStreamResponse applies one gRPC stream message with monotonic sequence, version, and
// tombstone guards, signaling GapDetected when an unexpected sequence jump occurs.
func (c *Cache) ApplyStreamResponse(resp *sentinelv1.StreamPoliciesResponse, now time.Time) StreamApplyResult {
	if resp == nil {
		return StreamApplyResult{}
	}
	if snap := resp.GetFullSnapshot(); snap != nil {
		c.ForceApplySnapshot(snap, now)
		return StreamApplyResult{AppliedSequence: c.LastSequence()}
	}

	var hook func(p *sentinelv1.PolicySpec)
	var upsertedPolicy *sentinelv1.PolicySpec
	var res StreamApplyResult

	c.mu.Lock()
	c.lastSyncAt = now

	if resp.GetHeartbeat() != nil {
		if resp.Sequence > c.lastSequence {
			// Heartbeat advertising a higher sequence than cached implies missed deltas.
			if c.lastSequence > 0 {
				res.GapDetected = true
			}
			c.lastSequence = resp.Sequence
		}
		res.AppliedSequence = c.lastSequence
		c.mu.Unlock()
		return res
	}

	if resp.Sequence > 0 && c.lastSequence > 0 {
		if resp.Sequence <= c.lastSequence {
			res.AppliedSequence = c.lastSequence
			res.StaleIgnored = true
			c.mu.Unlock()
			return res
		}
		if resp.Sequence > c.lastSequence+1 {
			res.GapDetected = true
		}
	}
	if resp.Sequence > c.lastSequence {
		c.lastSequence = resp.Sequence
	}

	switch payload := resp.Payload.(type) {
	case *sentinelv1.StreamPoliciesResponse_TenantDelta:
		d := payload.TenantDelta
		if d != nil && d.Tenant != nil && d.Tenant.TenantId != "" {
			if d.Deleted {
				delete(c.tenants, d.Tenant.TenantId)
			} else if cur, ok := c.tenants[d.Tenant.TenantId]; !ok || d.Tenant.Version >= cur.Version {
				c.tenants[d.Tenant.TenantId] = d.Tenant
			}
		}
	case *sentinelv1.StreamPoliciesResponse_RouteDelta:
		d := payload.RouteDelta
		if d != nil && d.Route != nil && d.Route.RouteId != "" {
			if d.Deleted {
				if curDel, ok := c.deletedRoutes[d.Route.RouteId]; !ok || d.Route.Version >= curDel {
					c.deletedRoutes[d.Route.RouteId] = d.Route.Version
				}
				if cur, ok := c.routes[d.Route.RouteId]; !ok || d.Route.Version >= cur.Version {
					delete(c.routes, d.Route.RouteId)
				}
			} else {
				if delVer, dead := c.deletedRoutes[d.Route.RouteId]; dead && d.Route.Version <= delVer {
					// Ignore stale pre-deletion upsert
				} else if cur, ok := c.routes[d.Route.RouteId]; !ok || d.Route.Version >= cur.Version {
					delete(c.deletedRoutes, d.Route.RouteId)
					c.routes[d.Route.RouteId] = d.Route
				}
			}
		}
	case *sentinelv1.StreamPoliciesResponse_PolicyDelta:
		d := payload.PolicyDelta
		if d != nil && d.Policy != nil && d.Policy.PolicyId != "" {
			if d.Deleted {
				if curDel, ok := c.deletedPolicies[d.Policy.PolicyId]; !ok || d.Policy.Version >= curDel {
					c.deletedPolicies[d.Policy.PolicyId] = d.Policy.Version
				}
				if cur, ok := c.policies[d.Policy.PolicyId]; !ok || d.Policy.Version >= cur.Version {
					delete(c.policies, d.Policy.PolicyId)
				}
			} else {
				if delVer, dead := c.deletedPolicies[d.Policy.PolicyId]; dead && d.Policy.Version <= delVer {
					// Ignore stale pre-deletion upsert so deleted policies never resurrect.
				} else if cur, ok := c.policies[d.Policy.PolicyId]; !ok || d.Policy.Version >= cur.Version {
					delete(c.deletedPolicies, d.Policy.PolicyId)
					c.policies[d.Policy.PolicyId] = d.Policy
					if d.Policy.Enabled {
						upsertedPolicy = d.Policy
					}
				}
			}
		}
	case *sentinelv1.StreamPoliciesResponse_Revocation:
		c.applyRevocationLocked(payload.Revocation, now)
	}

	c.rebuildIndexesLocked()
	res.AppliedSequence = c.lastSequence
	hook = c.onPolicySync
	c.mu.Unlock()

	if hook != nil && upsertedPolicy != nil {
		hook(upsertedPolicy)
	}
	return res
}

func (c *Cache) applyRevocationLocked(rev *sentinelv1.RevocationEntry, now time.Time) {
	if rev == nil {
		return
	}
	exp := now.Add(24 * time.Hour)
	if rev.ExpiresAt != nil && rev.ExpiresAt.AsTime().After(now) {
		exp = rev.ExpiresAt.AsTime()
	}
	if rev.TokenJti != "" {
		c.revokedJTIs[rev.TokenJti] = exp
	}
	if rev.ClientId != "" {
		c.revokedClis[rev.ClientId] = exp
	}
}

func (c *Cache) LastSequence() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastSequence
}

func (c *Cache) LastSyncAt() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastSyncAt
}

func (c *Cache) HasSynced() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return !c.lastSyncAt.IsZero()
}

// IsStale reports whether the policy cache has never synced or exceeded maxStaleness without a
// heartbeat, delta, or snapshot from Arbiter.
func (c *Cache) IsStale(now time.Time, maxStaleness time.Duration) bool {
	c.mu.RLock()
	last := c.lastSyncAt
	c.mu.RUnlock()
	if last.IsZero() {
		return true
	}
	if maxStaleness > 0 && now.Sub(last) > maxStaleness {
		return true
	}
	return false
}

// TenantStatus returns whether the tenant exists in the cache and whether it is ACTIVE.
func (c *Cache) TenantStatus(tenantID string) (exists bool, active bool) {
	c.mu.RLock()
	t, ok := c.tenants[tenantID]
	c.mu.RUnlock()
	if !ok || t == nil {
		return false, false
	}
	return true, t.Status == sentinelv1.TenantStatus_TENANT_STATUS_ACTIVE
}

// IsRevoked checks cached token JTI and client ID revocations.
func (c *Cache) IsRevoked(jti, clientID string, now time.Time) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if jti != "" {
		if exp, ok := c.revokedJTIs[jti]; ok && exp.After(now) {
			return true
		}
	}
	if clientID != "" {
		if exp, ok := c.revokedClis[clientID]; ok && exp.After(now) {
			return true
		}
	}
	return false
}

func (c *Cache) rebuildIndexesLocked() {
	rByT := make(map[string][]*sentinelv1.RouteSpec)
	for _, r := range c.routes {
		if !r.Enabled {
			continue
		}
		rByT[r.TenantId] = append(rByT[r.TenantId], r)
	}
	for tid, list := range rByT {
		sort.Slice(list, func(i, j int) bool {
			si := specificityScore(list[i].PathPattern)
			sj := specificityScore(list[j].PathPattern)
			if si != sj {
				return si > sj
			}
			ai := strings.EqualFold(list[i].Method, "ANY")
			aj := strings.EqualFold(list[j].Method, "ANY")
			if ai != aj {
				return !ai
			}
			if list[i].Priority != list[j].Priority {
				return list[i].Priority < list[j].Priority
			}
			return list[i].RouteId < list[j].RouteId
		})
		rByT[tid] = list
	}
	c.routesByTenant = rByT

	pByR := make(map[string]map[string][]*sentinelv1.PolicySpec)
	pDef := make(map[string][]*sentinelv1.PolicySpec)
	for _, p := range c.policies {
		if !p.Enabled {
			continue
		}
		if p.RouteId != "" {
			rm, ok := pByR[p.TenantId]
			if !ok {
				rm = make(map[string][]*sentinelv1.PolicySpec)
				pByR[p.TenantId] = rm
			}
			rm[p.RouteId] = append(rm[p.RouteId], p)
		} else {
			pDef[p.TenantId] = append(pDef[p.TenantId], p)
		}
	}
	sortPolicies := func(list []*sentinelv1.PolicySpec) {
		sort.Slice(list, func(i, j int) bool {
			if list[i].Priority != list[j].Priority {
				return list[i].Priority < list[j].Priority
			}
			return list[i].PolicyId < list[j].PolicyId
		})
	}
	for _, rm := range pByR {
		for _, list := range rm {
			sortPolicies(list)
		}
	}
	for _, list := range pDef {
		sortPolicies(list)
	}
	c.policiesByRoute = pByR
	c.policiesDefault = pDef
}

// MatchRoute mirrors Arbiter's RoutePolicyMatcher precedence:
// exact path > longest static prefix > wildcard; exact HTTP method > ANY; lowest priority; route ID.
func (c *Cache) MatchRoute(tenantID, method, reqPath string) (*sentinelv1.RouteSpec, bool) {
	normMethod := strings.ToUpper(strings.TrimSpace(method))
	if normMethod == "" {
		normMethod = "GET"
	}
	normPath := reqPath
	if normPath == "" {
		normPath = "/"
	}

	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, r := range c.routesByTenant[tenantID] {
		rm := strings.ToUpper(r.Method)
		if rm != "ANY" && rm != normMethod {
			continue
		}
		if pathMatches(r.PathPattern, normPath) {
			return r, true
		}
	}
	return nil, false
}

// ResolvePolicy resolves the winning route-specific policy or falls back to the tenant-default policy.
func (c *Cache) ResolvePolicy(tenantID, routeID string, now time.Time) (*sentinelv1.PolicySpec, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if routeID != "" {
		if rm, ok := c.policiesByRoute[tenantID]; ok {
			for _, p := range rm[routeID] {
				if p.EffectiveFrom != nil && p.EffectiveFrom.AsTime().After(now) {
					continue
				}
				return p, true
			}
		}
	}
	for _, p := range c.policiesDefault[tenantID] {
		if p.EffectiveFrom != nil && p.EffectiveFrom.AsTime().After(now) {
			continue
		}
		return p, true
	}
	return nil, false
}

// ActivePolicies returns all currently enabled policies in the cache.
func (c *Cache) ActivePolicies() []*sentinelv1.PolicySpec {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*sentinelv1.PolicySpec, 0, len(c.policies))
	for _, p := range c.policies {
		if p.Enabled {
			out = append(out, p)
		}
	}
	return out
}

// ToRateConfig converts a protobuf PolicySpec into a tokenbucket.RateConfig.
func ToRateConfig(p *sentinelv1.PolicySpec) tokenbucket.RateConfig {
	mode := tokenbucket.ModeStrict
	switch p.EnforcementMode {
	case sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_5:
		mode = tokenbucket.ModeBounded5
	case sentinelv1.EnforcementMode_ENFORCEMENT_MODE_BOUNDED_20:
		mode = tokenbucket.ModeBounded20
	}
	cost := p.RequestCost
	if cost < 1 {
		cost = 1
	}
	winSec := p.QuotaWindowSeconds
	if winSec < 1 {
		winSec = 60
	}
	return tokenbucket.RateConfig{
		RequestsPerSecond:  p.RequestsPerSecond,
		BurstCapacity:      p.BurstCapacity,
		RequestCost:        cost,
		EnforcementMode:    mode,
		QuotaLimit:         p.QuotaLimit,
		QuotaWindowSeconds: winSec,
		PolicyVersion:      p.Version,
		Enabled:            p.Enabled,
	}
}

func pathMatches(pattern, requestPath string) bool {
	if pattern == requestPath {
		return true
	}
	if strings.HasSuffix(pattern, "/**") || strings.HasSuffix(pattern, "/*") {
		var prefix string
		if strings.HasSuffix(pattern, "/**") {
			prefix = pattern[:len(pattern)-3]
		} else {
			prefix = pattern[:len(pattern)-2]
		}
		if prefix == "" {
			return true
		}
		return requestPath == prefix || strings.HasPrefix(requestPath, prefix+"/")
	}
	return false
}

func specificityScore(pattern string) int {
	if !strings.Contains(pattern, "*") {
		return 10000 + len(pattern)
	}
	return len(strings.ReplaceAll(pattern, "*", ""))
}
