package tokenbucket

import (
	"hash/fnv"
	"math"
	"math/bits"
	"sync"
	"time"
)

const (
	numShards                 = 64
	microScale                = int64(1_000_000)
	defaultMaxPerShard        = 4096
	defaultMaxRetiredPerShard = 8192
)

type Option func(*Engine)

func WithClock(clock Clock) Option {
	return func(e *Engine) {
		if clock != nil {
			e.clock = clock
		}
	}
}

func WithNodeIdentity(gatewayID string, nodeEpoch int64) Option {
	return func(e *Engine) {
		e.gatewayID = gatewayID
		if nodeEpoch > 0 {
			e.nodeEpoch = nodeEpoch
		}
	}
}

func WithMaxBucketsPerShard(max int) Option {
	return func(e *Engine) {
		if max > 0 {
			e.maxPerShard = max
		}
	}
}

func WithMaxRetiredPerShard(max int) Option {
	return func(e *Engine) {
		if max > 0 {
			e.maxRetiredPerShard = max
		}
	}
}

func WithRenewLowWatermarkRatio(ratio float64) Option {
	return func(e *Engine) {
		if ratio > 0 && ratio < 1 {
			e.renewRatio = ratio
		}
	}
}

func WithRenewLeadTime(d time.Duration) Option {
	return func(e *Engine) {
		if d > 0 {
			e.renewLeadTime = d
		}
	}
}

type bucketEntry struct {
	key         BucketKey
	cfg         RateConfig
	microTokens int64
	lastRefill  time.Time
	lastAccess  time.Time
	lease       *LeaseState
	loans       []*BorrowedLoan
}

type borrowedLoanTombstone struct {
	LoanID          string
	BorrowerNodeID  string
	BorrowerEpoch   int64
	LenderNodeID    string
	SourceLeaseID   string
	PolicyVersion   int64
	WindowStart     time.Time
	WindowEnd       time.Time
	ExpiresAt       time.Time
	GrantedAmount   int64
	Consumed        int64
	Accepted        bool
	Terminal        bool
	RejectionReason string
}

type shard struct {
	mu                 sync.Mutex
	entries            map[BucketKey]*bucketEntry
	leaseLedger        map[string]*LeaseState
	borrowedTombstones map[string]*borrowedLoanTombstone
}

// Engine is a sharded, thread-safe local rate-limiter and finite lease ledger.
// Local token-bucket replenishment can never create global quota credits beyond
// the active LeaseState or active peer BorrowedLoans.
type Engine struct {
	shards             [numShards]shard
	clock              Clock
	gatewayID          string
	nodeEpoch          int64
	maxPerShard        int
	maxRetiredPerShard int
	renewRatio         float64
	renewLeadTime      time.Duration
	degradedMu         sync.RWMutex
	arbiterDown        bool
}

func NewEngine(opts ...Option) *Engine {
	e := &Engine{
		clock:              RealClock{},
		maxPerShard:        defaultMaxPerShard,
		maxRetiredPerShard: defaultMaxRetiredPerShard,
		renewRatio:         0.25,
		renewLeadTime:      5 * time.Second,
	}
	for _, opt := range opts {
		opt(e)
	}
	for i := range e.shards {
		e.shards[i].entries = make(map[BucketKey]*bucketEntry)
		e.shards[i].leaseLedger = make(map[string]*LeaseState)
		e.shards[i].borrowedTombstones = make(map[string]*borrowedLoanTombstone)
	}
	return e
}

func (e *Engine) SetArbiterDegraded(down bool) {
	e.degradedMu.Lock()
	e.arbiterDown = down
	e.degradedMu.Unlock()
}

func (e *Engine) IsArbiterDegraded() bool {
	e.degradedMu.RLock()
	down := e.arbiterDown
	e.degradedMu.RUnlock()
	return down
}

func (e *Engine) shardFor(key BucketKey) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key.TenantID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(key.PolicyID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(key.RouteID))
	return &e.shards[h.Sum32()&(numShards-1)]
}

func (e *Engine) getOrCreateLocked(s *shard, key BucketKey, cfg RateConfig, now time.Time) *bucketEntry {
	entry, ok := s.entries[key]
	if ok {
		// Reject stale policy versions monotonically so older versions never overwrite newer ones.
		if cfg.PolicyVersion < entry.cfg.PolicyVersion {
			entry.lastAccess = now
			return entry
		}
		if entry.cfg.PolicyVersion != cfg.PolicyVersion ||
			entry.cfg.RequestsPerSecond != cfg.RequestsPerSecond ||
			entry.cfg.BurstCapacity != cfg.BurstCapacity ||
			entry.cfg.QuotaLimit != cfg.QuotaLimit ||
			entry.cfg.EnforcementMode != cfg.EnforcementMode ||
			entry.cfg.QuotaWindowSeconds != cfg.QuotaWindowSeconds ||
			entry.cfg.Enabled != cfg.Enabled {
			burstMicro := cfg.BurstCapacity * microScale
			if entry.microTokens > burstMicro {
				entry.microTokens = burstMicro
			}
			if entry.lease != nil && cfg.PolicyVersion >= entry.cfg.PolicyVersion {
				// Apply downward quota limits via EffectiveCap without EVER decreasing historical Consumed.
				if cfg.QuotaLimit < entry.cfg.QuotaLimit || (entry.lease.HasPolicyCap && cfg.QuotaLimit < entry.lease.EffectiveCap) {
					entry.lease.HasPolicyCap = true
					entry.lease.EffectiveCap = cfg.QuotaLimit
				}
				// Transition to STRICT immediately suppresses unspent standby without altering StandbyConsumed.
				if cfg.EnforcementMode == ModeStrict {
					entry.lease.EnforcementMode = ModeStrict
				} else if cfg.PolicyVersion > entry.cfg.PolicyVersion {
					entry.lease.EnforcementMode = cfg.EnforcementMode
				}
			}
			entry.cfg = cfg
		}
		entry.lastAccess = now
		return entry
	}
	if len(s.entries) >= e.maxPerShard {
		e.evictOldestExpiredLocked(s, now)
	}
	// Enforce hard shard memory ceiling without ever evicting active-window/loan accounting state.
	if len(s.entries) >= e.maxPerShard {
		return nil
	}
	entry = &bucketEntry{
		key:         key,
		cfg:         cfg,
		microTokens: cfg.BurstCapacity * microScale,
		lastRefill:  now,
		lastAccess:  now,
	}
	s.entries[key] = entry
	return entry
}

// evictOldestExpiredLocked only evicts idle entries whose lease window has already ended and that hold no active loans.
// Active or current-window leases are never evicted because dropping them would lose consumed counters.
func (e *Engine) evictOldestExpiredLocked(s *shard, now time.Time) {
	var oldestKey BucketKey
	var oldestTime time.Time
	found := false
	for k, v := range s.entries {
		if v.lease != nil && now.Before(v.lease.WindowEnd) {
			continue
		}
		if len(v.loans) > 0 {
			continue
		}
		if !found || v.lastAccess.Before(oldestTime) {
			oldestKey = k
			oldestTime = v.lastAccess
			found = true
		}
	}
	if found {
		delete(s.entries, oldestKey)
	}
}

// Allow checks both local token-bucket pacing and global authorized lease credits atomically.
func (e *Engine) Allow(key BucketKey, cfg RateConfig, cost int64) Decision {
	if cost <= 0 {
		if cfg.RequestCost > 0 {
			cost = cfg.RequestCost
		} else {
			cost = 1
		}
	}
	if !cfg.Enabled || cfg.RequestsPerSecond <= 0 || cfg.BurstCapacity <= 0 {
		return Decision{Allowed: false, DenyReason: DenyPolicyDisabled, QuotaLimit: cfg.QuotaLimit}
	}
	if cost > cfg.BurstCapacity {
		return Decision{Allowed: false, DenyReason: DenyInvalidCost, QuotaLimit: cfg.QuotaLimit}
	}

	now := e.clock.Now()
	arbiterDown := e.IsArbiterDegraded()

	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := e.getOrCreateLocked(s, key, cfg, now)
	if entry == nil {
		return Decision{Allowed: false, DenyReason: DenyCapacityExceeded, QuotaLimit: cfg.QuotaLimit}
	}
	if !entry.cfg.Enabled {
		return Decision{Allowed: false, DenyReason: DenyPolicyDisabled, QuotaLimit: entry.cfg.QuotaLimit}
	}
	replenishBucket(entry, entry.cfg, now)

	costMicro := cost * microScale
	rateTokens := entry.microTokens / microScale
	availQuota := e.availableQuotaLocked(entry, now, arbiterDown)

	if entry.microTokens < costMicro {
		retryNs := computeRetryDuration(costMicro-entry.microTokens, entry.cfg.RequestsPerSecond)
		return Decision{
			Allowed:        false,
			DenyReason:     DenyRateExceeded,
			RemainingRate:  rateTokens,
			RemainingQuota: availQuota,
			QuotaLimit:     entry.cfg.QuotaLimit,
			ResetAt:        windowEndOrNextSecond(entry, now, entry.cfg),
			RetryAfter:     retryNs,
			NeedRenewal:    needsRenewalLocked(entry, now, e.renewRatio, e.renewLeadTime),
		}
	}

	if availQuota < cost {
		return Decision{
			Allowed:        false,
			DenyReason:     DenyQuotaExhausted,
			RemainingRate:  rateTokens,
			RemainingQuota: availQuota,
			QuotaLimit:     entry.cfg.QuotaLimit,
			ResetAt:        windowEndOrNextSecond(entry, now, entry.cfg),
			RetryAfter:     time.Second,
			NeedRenewal:    true,
		}
	}

	// Both local rate and global lease credits are verified: deduct atomically.
	entry.microTokens -= costMicro
	deduction := e.deductQuotaLocked(s, entry, cost, now, arbiterDown)
	remQuota := e.availableQuotaLocked(entry, now, arbiterDown)

	var primaryLoan string
	if len(deduction.usedLoanIDs) > 0 {
		primaryLoan = deduction.usedLoanIDs[0]
	}

	return Decision{
		Allowed:        true,
		RemainingRate:  entry.microTokens / microScale,
		RemainingQuota: remQuota,
		QuotaLimit:     entry.cfg.QuotaLimit,
		ResetAt:        windowEndOrNextSecond(entry, now, entry.cfg),
		LeaseID:        deduction.leaseID,
		UsedLoanID:     primaryLoan,
		UsedLoanIDs:    deduction.usedLoanIDs,
		RegularUsed:    deduction.regularUsed,
		StandbyUsed:    deduction.standbyUsed,
		BorrowedUsed:   deduction.borrowedUsed,
		UsedStandby:    deduction.standbyUsed > 0,
		NeedRenewal:    needsRenewalLocked(entry, now, e.renewRatio, e.renewLeadTime),
	}
}

func replenishBucket(entry *bucketEntry, cfg RateConfig, now time.Time) {
	burstMicro := cfg.BurstCapacity * microScale
	if entry.microTokens >= burstMicro {
		entry.microTokens = burstMicro
		entry.lastRefill = now
		return
	}
	elapsed := now.Sub(entry.lastRefill)
	if elapsed <= 0 {
		return
	}
	entry.lastRefill = now
	rateMicroPerSec := uint64(math.Round(cfg.RequestsPerSecond * float64(microScale)))
	if rateMicroPerSec == 0 {
		return
	}
	hi, lo := bits.Mul64(uint64(elapsed.Nanoseconds()), rateMicroPerSec)
	const billion = uint64(1_000_000_000)
	if hi >= billion {
		entry.microTokens = burstMicro
		return
	}
	added, _ := bits.Div64(hi, lo, billion)
	maxAdd := uint64(burstMicro - entry.microTokens)
	if added >= maxAdd {
		entry.microTokens = burstMicro
	} else {
		entry.microTokens += int64(added)
	}
}

func (e *Engine) borrowedLoanEligibleLocked(entry *bucketEntry, loan *BorrowedLoan, now time.Time) bool {
	if loan.Available(now) <= 0 {
		return false
	}
	if entry.cfg.PolicyVersion > 0 && loan.PolicyVersion > 0 && loan.PolicyVersion < entry.cfg.PolicyVersion {
		return false
	}
	if entry.lease != nil && !entry.lease.WindowStart.IsZero() && !loan.WindowStart.IsZero() &&
		!loan.WindowStart.Equal(entry.lease.WindowStart) {
		return false
	}
	if e.gatewayID != "" && loan.BorrowerNodeID != "" && loan.BorrowerNodeID != e.gatewayID {
		return false
	}
	if e.nodeEpoch > 0 && loan.BorrowerEpoch > 0 && loan.BorrowerEpoch != e.nodeEpoch {
		return false
	}
	return true
}

func (e *Engine) availableQuotaLocked(entry *bucketEntry, now time.Time, arbiterDown bool) int64 {
	var total int64
	if entry.lease != nil {
		total += entry.lease.RegularRemaining(now)
		total += entry.lease.StandbyRemaining(now, arbiterDown)
	}
	for _, loan := range entry.loans {
		if e.borrowedLoanEligibleLocked(entry, loan, now) {
			total += loan.Available(now)
		}
	}
	return total
}

type quotaDeduction struct {
	leaseID      string
	usedLoanIDs  []string
	regularUsed  int64
	standbyUsed  int64
	borrowedUsed int64
}

func (e *Engine) deductQuotaLocked(s *shard, entry *bucketEntry, cost int64, now time.Time, arbiterDown bool) quotaDeduction {
	rem := cost
	var out quotaDeduction

	if entry.lease != nil {
		reg := entry.lease.RegularRemaining(now)
		if reg > 0 {
			take := minInt64(rem, reg)
			entry.lease.Consumed += take
			rem -= take
			out.regularUsed = take
			out.leaseID = entry.lease.LeaseID
		}
	}
	if rem > 0 {
		for _, loan := range entry.loans {
			if !e.borrowedLoanEligibleLocked(entry, loan, now) {
				continue
			}
			avail := loan.Available(now)
			if avail > 0 {
				take := minInt64(rem, avail)
				loan.Consumed += take
				if tomb := s.borrowedTombstones[loan.LoanID]; tomb != nil {
					if loan.Consumed > tomb.Consumed {
						tomb.Consumed = loan.Consumed
					}
					if loan.Remaining() == 0 {
						tomb.Terminal = true
						tomb.RejectionReason = "EXHAUSTED"
					}
				}
				rem -= take
				out.borrowedUsed += take
				out.usedLoanIDs = append(out.usedLoanIDs, loan.LoanID)
				if rem == 0 {
					break
				}
			}
		}
	}
	if rem > 0 && entry.lease != nil {
		sbAvail := entry.lease.StandbyRemaining(now, arbiterDown)
		if sbAvail > 0 {
			take := minInt64(rem, sbAvail)
			entry.lease.StandbyConsumed += take
			rem -= take
			out.standbyUsed = take
			out.leaseID = entry.lease.LeaseID
		}
	}
	return out
}

func needsRenewalLocked(entry *bucketEntry, now time.Time, ratio float64, lead time.Duration) bool {
	if entry.lease == nil || entry.lease.Closed {
		return true
	}
	if entry.lease.PolicyVersion < entry.cfg.PolicyVersion {
		return true
	}
	if !now.Before(entry.lease.ExpiresAt.Add(-lead)) {
		return true
	}
	if entry.lease.Allocated <= 0 {
		return true
	}
	rem := entry.lease.RegularRemaining(now)
	return float64(rem) <= float64(entry.lease.Allocated)*ratio
}

func computeRetryDuration(deficitMicro int64, rps float64) time.Duration {
	if rps <= 0 || deficitMicro <= 0 {
		return time.Second
	}
	secs := float64(deficitMicro) / (rps * float64(microScale))
	d := time.Duration(math.Ceil(secs * float64(time.Millisecond) * 1000.0))
	if d < time.Millisecond {
		return time.Millisecond
	}
	return d
}

func windowEndOrNextSecond(entry *bucketEntry, now time.Time, cfg RateConfig) time.Time {
	if entry.lease != nil && !entry.lease.WindowEnd.IsZero() {
		return entry.lease.WindowEnd
	}
	if cfg.QuotaWindowSeconds > 0 {
		w := cfg.QuotaWindowSeconds
		start := (now.Unix() / w) * w
		return time.Unix(start+w, 0).UTC()
	}
	return now.Add(time.Second).UTC()
}

// ApplyPolicy applies a new RateConfig to a cached bucket monotonically without reducing consumed counters.
func (e *Engine) ApplyPolicy(key BucketKey, cfg RateConfig) {
	now := e.clock.Now()
	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	e.getOrCreateLocked(s, key, cfg, now)
}

// UpsertLease installs or renews a lease received from Arbiter without losing local consumed,
// standby-consumed, or loaned-out accounting, and rejects stale/closed lease updates.
func (e *Engine) UpsertLease(key BucketKey, cfg RateConfig, incoming LeaseState) {
	now := e.clock.Now()
	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()

	pruneLedgerLocked(s, now, e.maxRetiredPerShard)
	pruneBorrowedTombstonesLocked(s, now)
	entry := e.getOrCreateLocked(s, key, cfg, now)
	if entry == nil {
		return
	}

	// Reject leases stamped with a superseded policy version once a newer policy version is active.
	if incoming.PolicyVersion > 0 && entry.cfg.PolicyVersion > 0 && incoming.PolicyVersion < entry.cfg.PolicyVersion {
		return
	}

	// If incoming LeaseID was already recorded in shard leaseLedger, preserve all local consumption and closed state.
	if hist, seen := s.leaseLedger[incoming.LeaseID]; seen {
		if hist.Closed {
			return
		}
		if incoming.FencingToken >= hist.FencingToken {
			if incoming.Allocated > hist.Allocated {
				hist.Allocated = incoming.Allocated
			}
			if incoming.StandbyAllocated > hist.StandbyAllocated {
				hist.StandbyAllocated = incoming.StandbyAllocated
			}
			if incoming.ExpiresAt.After(hist.ExpiresAt) {
				hist.ExpiresAt = incoming.ExpiresAt
			}
			hist.WindowEnd = incoming.WindowEnd
			if incoming.PolicyVersion > hist.PolicyVersion {
				hist.PolicyVersion = incoming.PolicyVersion
			}
			hist.FencingToken = incoming.FencingToken
			hist.EnforcementMode = incoming.EnforcementMode
		}
		if entry.lease == nil || entry.lease.LeaseID == hist.LeaseID {
			entry.lease = hist
		}
		return
	}

	// Reject out-of-order stale lease installation relative to an existing newer/active lease.
	if entry.lease != nil && entry.lease.LeaseID != incoming.LeaseID {
		if incoming.WindowStart.Before(entry.lease.WindowStart) {
			return
		}
		if incoming.WindowStart.Equal(entry.lease.WindowStart) && !entry.lease.Closed &&
			incoming.FencingToken < entry.lease.FencingToken {
			return
		}
		if entry.lease.HasPolicyCap && incoming.PolicyVersion <= entry.cfg.PolicyVersion {
			incoming.HasPolicyCap = true
			incoming.EffectiveCap = entry.lease.EffectiveCap
		}
	}

	copyLease := incoming
	if copyLease.LentLoans == nil {
		copyLease.LentLoans = make(map[string]*LentLoan)
	}
	if entry.cfg.EnforcementMode == ModeStrict {
		copyLease.EnforcementMode = ModeStrict
	}
	s.leaseLedger[copyLease.LeaseID] = &copyLease
	entry.lease = &copyLease

	// Prune loans from prior windows when installing a new window's lease and tombstone them permanently.
	kept := entry.loans[:0]
	for _, l := range entry.loans {
		if l.WindowStart.Equal(incoming.WindowStart) && !l.Frozen && now.Before(l.WindowEnd) {
			kept = append(kept, l)
		} else {
			l.Frozen = true
			if tomb := s.borrowedTombstones[l.LoanID]; tomb != nil {
				if l.Consumed > tomb.Consumed {
					tomb.Consumed = l.Consumed
				}
				tomb.Terminal = true
			}
		}
	}
	entry.loans = kept
}

func pruneLedgerLocked(s *shard, now time.Time, maxRetired int) {
	cutoff := 2 * time.Minute
	for id, l := range s.leaseLedger {
		if !now.Before(l.WindowEnd.Add(cutoff)) {
			delete(s.leaseLedger, id)
		}
	}
	if maxRetired > 0 && len(s.leaseLedger) > maxRetired {
		for id, l := range s.leaseLedger {
			if len(s.leaseLedger) <= maxRetired {
				break
			}
			// Never evict leases whose window has not ended yet or that remain unclosed/active.
			if (l.Closed || !now.Before(l.ExpiresAt)) && !now.Before(l.WindowEnd) {
				delete(s.leaseLedger, id)
			}
		}
	}
}

func pruneBorrowedTombstonesLocked(s *shard, now time.Time) {
	cutoff := 2 * time.Minute
	for id, t := range s.borrowedTombstones {
		exp := t.WindowEnd
		if t.ExpiresAt.After(exp) {
			exp = t.ExpiresAt
		}
		// Never evict replay-protection tombstones while replay remains possible (window/expiry + 2m grace).
		if t.Terminal && !now.Before(exp.Add(cutoff)) {
			delete(s.borrowedTombstones, id)
		}
	}
}

// insertBorrowedTombstoneLocked centralizes bounded tombstone insertion without exceeding maxRetired
// or evicting active replay-protection state before safety grace expires.
func insertBorrowedTombstoneLocked(s *shard, tomb *borrowedLoanTombstone, now time.Time, maxRetired int) bool {
	if tomb == nil || tomb.LoanID == "" {
		return false
	}
	pruneBorrowedTombstonesLocked(s, now)
	if _, exists := s.borrowedTombstones[tomb.LoanID]; exists {
		return true
	}
	if maxRetired > 0 && len(s.borrowedTombstones) >= maxRetired {
		return false
	}
	s.borrowedTombstones[tomb.LoanID] = tomb
	return true
}

// GetLeaseSnapshot returns a copy of the active lease state for background renewal/lending.
func (e *Engine) GetLeaseSnapshot(key BucketKey) (LeaseState, bool) {
	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok || entry.lease == nil {
		return LeaseState{}, false
	}
	snap := *entry.lease
	if entry.lease.LentLoans != nil {
		snap.LentLoans = make(map[string]*LentLoan, len(entry.lease.LentLoans))
		for k, v := range entry.lease.LentLoans {
			cp := *v
			snap.LentLoans[k] = &cp
		}
	}
	return snap, true
}

// ReserveForLoan atomically subtracts amount from the local active lease before sending a LoanGrant,
// enforcing idempotency by unique loanID.
func (e *Engine) ReserveForLoan(
	key BucketKey,
	loanID string,
	borrowerNodeID string,
	windowStart time.Time,
	policyVersion int64,
	amount int64,
	expiresAt time.Time,
) (LeaseState, LentLoan, bool) {
	return e.ReserveForLoanWithEpoch(key, loanID, borrowerNodeID, 1, windowStart, policyVersion, amount, expiresAt)
}

// ReserveForLoanWithEpoch atomically reserves outbound peer loan capacity bound to borrower identity & epoch.
func (e *Engine) ReserveForLoanWithEpoch(
	key BucketKey,
	loanID string,
	borrowerNodeID string,
	borrowerEpoch int64,
	windowStart time.Time,
	policyVersion int64,
	amount int64,
	expiresAt time.Time,
) (LeaseState, LentLoan, bool) {
	if amount <= 0 || loanID == "" || borrowerNodeID == "" || borrowerEpoch < 1 {
		return LeaseState{}, LentLoan{}, false
	}
	now := e.clock.Now()
	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.entries[key]
	if !ok || entry.lease == nil {
		return LeaseState{}, LentLoan{}, false
	}
	if entry.lease.LentLoans == nil {
		entry.lease.LentLoans = make(map[string]*LentLoan)
	}
	if existing, dup := entry.lease.LentLoans[loanID]; dup {
		if existing.BorrowerNodeID == borrowerNodeID &&
			existing.BorrowerEpoch == borrowerEpoch &&
			existing.Amount == amount &&
			existing.PolicyVersion == policyVersion {
			return *entry.lease, *existing, true
		}
		return LeaseState{}, LentLoan{}, false
	}
	if entry.lease.Closed || !entry.lease.WindowStart.Equal(windowStart) || entry.lease.PolicyVersion != policyVersion {
		return LeaseState{}, LentLoan{}, false
	}
	rem := entry.lease.RegularRemaining(now)
	if rem < amount {
		return LeaseState{}, LentLoan{}, false
	}
	if expiresAt.IsZero() || expiresAt.After(entry.lease.ExpiresAt) {
		expiresAt = entry.lease.ExpiresAt
	}
	if expiresAt.After(entry.lease.WindowEnd) {
		expiresAt = entry.lease.WindowEnd
	}
	if !now.Before(expiresAt) {
		return LeaseState{}, LentLoan{}, false
	}

	entry.lease.LoanedOut += amount
	lent := &LentLoan{
		LoanID:         loanID,
		SourceLeaseID:  entry.lease.LeaseID,
		BorrowerNodeID: borrowerNodeID,
		BorrowerEpoch:  borrowerEpoch,
		PolicyVersion:  policyVersion,
		Amount:         amount,
		ExpiresAt:      expiresAt,
		State:          LoanStateReservedGranted,
	}
	entry.lease.LentLoans[loanID] = lent
	return *entry.lease, *lent, true
}

// AckLentLoan transitions a reserved loan grant to ACTIVE_GRANTED once borrower acknowledges receipt.
func (e *Engine) AckLentLoan(key BucketKey, loanID string) bool {
	return e.AckLentLoanForBorrower(key, loanID, "", 0)
}

// AckLentLoanForBorrower validates ownership (borrowerID + borrowerEpoch) before acknowledging.
func (e *Engine) AckLentLoanForBorrower(key BucketKey, loanID, borrowerID string, borrowerEpoch int64) bool {
	now := e.clock.Now()
	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok || entry.lease == nil || entry.lease.LentLoans == nil {
		return false
	}
	loan, ok := entry.lease.LentLoans[loanID]
	if !ok {
		return false
	}
	if borrowerID != "" && loan.BorrowerNodeID != borrowerID {
		return false
	}
	if borrowerEpoch > 0 && loan.BorrowerEpoch > 0 && loan.BorrowerEpoch != borrowerEpoch {
		return false
	}
	if entry.lease.Closed || !now.Before(loan.ExpiresAt) || loan.State == LoanStateExpiredUncertain {
		return false
	}
	if loan.State == LoanStateReservedGranted {
		loan.State = LoanStateActiveGranted
	}
	return loan.State == LoanStateActiveGranted || loan.State == LoanStateReturnedReconciled
}

// ReconcileReturnedLoan credits provably unused tokens back to LoanedOut once and only once per loanID,
// enforcing conservation across duplicate ReturnLoan RPCs and expired/closed leases.
func (e *Engine) ReconcileReturnedLoan(
	key BucketKey,
	loanID string,
	sourceLeaseID string,
	consumed int64,
	unused int64,
) (reconciled bool, duplicate bool, returnedAmount int64, state LoanOwnershipState, reason string) {
	return e.ReconcileReturnedLoanForBorrower(key, loanID, sourceLeaseID, "", 0, consumed, unused)
}

// ReconcileReturnedLoanForBorrower validates borrower identity & epoch ownership in addition to conservation.
func (e *Engine) ReconcileReturnedLoanForBorrower(
	key BucketKey,
	loanID string,
	sourceLeaseID string,
	borrowerID string,
	borrowerEpoch int64,
	consumed int64,
	unused int64,
) (reconciled bool, duplicate bool, returnedAmount int64, state LoanOwnershipState, reason string) {
	if loanID == "" {
		return false, false, 0, "", "MISSING_LOAN_ID"
	}
	now := e.clock.Now()
	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()

	lease := s.leaseLedger[sourceLeaseID]
	if lease == nil {
		if entry, ok := s.entries[key]; ok && entry.lease != nil && entry.lease.LeaseID == sourceLeaseID {
			lease = entry.lease
		}
	}
	if lease == nil || lease.LentLoans == nil {
		return false, false, 0, "", "LOAN_NOT_FOUND"
	}
	loan, ok := lease.LentLoans[loanID]
	if !ok {
		return false, false, 0, "", "LOAN_NOT_FOUND"
	}
	if borrowerID != "" && loan.BorrowerNodeID != borrowerID {
		return false, false, 0, loan.State, "BORROWER_IDENTITY_MISMATCH"
	}
	if borrowerEpoch > 0 && loan.BorrowerEpoch > 0 && loan.BorrowerEpoch != borrowerEpoch {
		return false, false, 0, loan.State, "BORROWER_EPOCH_MISMATCH"
	}

	if loan.State == LoanStateReturnedReconciled {
		if consumed == loan.ConsumedAmount && unused == loan.ReturnedUnused {
			return true, true, loan.ReturnedUnused, LoanStateReturnedReconciled, ""
		}
		return false, true, loan.ReturnedUnused, LoanStateReturnedReconciled, "RETURN_AMOUNT_CONFLICT"
	}
	if loan.State == LoanStateExpiredUncertain {
		return false, false, 0, LoanStateExpiredUncertain, "LOAN_ALREADY_EXPIRED_UNCERTAIN"
	}
	if consumed < 0 || unused < 0 || consumed+unused != loan.Amount {
		return false, false, 0, loan.State, "LOAN_AMOUNT_MISMATCH"
	}
	if lease.Closed || !now.Before(lease.ExpiresAt) || !now.Before(lease.WindowEnd) || !now.Before(loan.ExpiresAt) {
		loan.State = LoanStateExpiredUncertain
		return false, false, 0, LoanStateExpiredUncertain, "SOURCE_LEASE_OR_LOAN_EXPIRED"
	}
	if lease.LoanedOut < unused {
		return false, false, 0, loan.State, "LOANED_OUT_INVARIANT_MISMATCH"
	}

	loan.ConsumedAmount = consumed
	loan.ReturnedUnused = unused
	loan.State = LoanStateReturnedReconciled
	lease.LoanedOut -= unused
	return true, false, unused, LoanStateReturnedReconciled, ""
}

// ExpireUncertainLentLoans retires unreturned expired loans conservatively without reclaiming capacity.
func (e *Engine) ExpireUncertainLentLoans(grace time.Duration) int {
	now := e.clock.Now()
	expiredCount := 0
	for i := range e.shards {
		s := &e.shards[i]
		s.mu.Lock()
		for _, lease := range s.leaseLedger {
			for _, loan := range lease.LentLoans {
				if (loan.State == LoanStateReservedGranted || loan.State == LoanStateActiveGranted) &&
					!now.Before(loan.ExpiresAt.Add(grace)) {
					loan.State = LoanStateExpiredUncertain
					expiredCount++
				}
			}
		}
		s.mu.Unlock()
	}
	return expiredCount
}

// ApplyBorrowedLoan attaches peer-loaned credits once per unique LoanID using bounded shard tombstones
// and returns a structured ApplyBorrowedLoanResult distinguishing new, duplicate, partial, terminal, and capacity-rejected grants.
func (e *Engine) ApplyBorrowedLoan(key BucketKey, cfg RateConfig, loan BorrowedLoan) ApplyBorrowedLoanResult {
	if loan.LoanID == "" || loan.GrantedAmount <= 0 || loan.LenderNodeID == "" || loan.SourceLeaseID == "" {
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, Reason: "INVALID_LOAN_FIELDS"}
	}
	if loan.WindowStart.IsZero() || loan.WindowEnd.IsZero() || loan.ExpiresAt.IsZero() {
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, Reason: "INVALID_LOAN_FIELDS"}
	}
	if e.gatewayID != "" && loan.BorrowerNodeID != "" && loan.BorrowerNodeID != e.gatewayID {
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, Reason: "BORROWER_NODE_MISMATCH"}
	}
	if e.nodeEpoch > 0 && loan.BorrowerEpoch > 0 && loan.BorrowerEpoch != e.nodeEpoch {
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, Reason: "BORROWER_EPOCH_MISMATCH"}
	}

	now := e.clock.Now()
	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()

	pruneBorrowedTombstonesLocked(s, now)

	existingEntry := s.entries[key]
	if existingEntry != nil {
		for _, existing := range existingEntry.loans {
			if existing.LoanID == loan.LoanID {
				supersededPolicy := existingEntry.cfg.PolicyVersion > 0 && existing.PolicyVersion > 0 && existing.PolicyVersion < existingEntry.cfg.PolicyVersion
				windowChanged := existingEntry.lease != nil && !existingEntry.lease.WindowStart.IsZero() && !existing.WindowStart.IsZero() && !existing.WindowStart.Equal(existingEntry.lease.WindowStart)
				if existing.Frozen || !now.Before(existing.ExpiresAt) || !now.Before(existing.WindowEnd) || existing.Remaining() == 0 || supersededPolicy || windowChanged {
					return ApplyBorrowedLoanResult{
						Status:           ApplyLoanStatusTerminal,
						AcceptedBefore:   true,
						TerminalRecorded: true,
						Consumed:         existing.Consumed,
						GrantedAmount:    existing.GrantedAmount,
						Reason:           "DUPLICATE_TERMINAL",
					}
				}
				if existing.Consumed > 0 {
					return ApplyBorrowedLoanResult{
						Status:           ApplyLoanStatusDuplicatePartial,
						AcceptedBefore:   true,
						TerminalRecorded: true,
						Consumed:         existing.Consumed,
						GrantedAmount:    existing.GrantedAmount,
						Remaining:        existing.Remaining(),
						Reason:           "DUPLICATE_PARTIAL_CONSUMED",
					}
				}
				return ApplyBorrowedLoanResult{
					Status:           ApplyLoanStatusDuplicate,
					AcceptedBefore:   true,
					TerminalRecorded: true,
					Consumed:         0,
					GrantedAmount:    existing.GrantedAmount,
					Remaining:        existing.Remaining(),
					Reason:           "DUPLICATE_ACTIVE",
				}
			}
		}
	}

	// Immutable LoanID tombstone prevents replay even after removal from active entry.loans.
	if tomb, seen := s.borrowedTombstones[loan.LoanID]; seen {
		if existingEntry != nil && tomb.Accepted {
			if (existingEntry.cfg.PolicyVersion > 0 && tomb.PolicyVersion > 0 && tomb.PolicyVersion < existingEntry.cfg.PolicyVersion) ||
				(existingEntry.lease != nil && !existingEntry.lease.WindowStart.IsZero() && !tomb.WindowStart.IsZero() && !tomb.WindowStart.Equal(existingEntry.lease.WindowStart)) {
				tomb.Terminal = true
				tomb.RejectionReason = "POLICY_OR_WINDOW_SUPERSEDED"
			}
		}
		if tomb.Terminal || (tomb.Accepted && tomb.Consumed >= tomb.GrantedAmount) || !now.Before(tomb.ExpiresAt) || !now.Before(tomb.WindowEnd) {
			return ApplyBorrowedLoanResult{
				Status:           ApplyLoanStatusTerminal,
				AcceptedBefore:   tomb.Accepted,
				TerminalRecorded: true,
				Consumed:         tomb.Consumed,
				GrantedAmount:    tomb.GrantedAmount,
				Remaining:        0,
				Reason:           "TOMBSTONE_TERMINAL",
			}
		}
		if tomb.Accepted && tomb.Consumed > 0 {
			return ApplyBorrowedLoanResult{
				Status:           ApplyLoanStatusDuplicatePartial,
				AcceptedBefore:   true,
				TerminalRecorded: true,
				Consumed:         tomb.Consumed,
				GrantedAmount:    tomb.GrantedAmount,
				Remaining:        tomb.GrantedAmount - tomb.Consumed,
				Reason:           "TOMBSTONE_PARTIAL_CONSUMED",
			}
		}
		if tomb.Accepted {
			return ApplyBorrowedLoanResult{
				Status:           ApplyLoanStatusDuplicate,
				AcceptedBefore:   true,
				TerminalRecorded: true,
				Consumed:         0,
				GrantedAmount:    tomb.GrantedAmount,
				Remaining:        tomb.GrantedAmount,
				Reason:           "TOMBSTONE_DUPLICATE",
			}
		}
		return ApplyBorrowedLoanResult{
			Status:           ApplyLoanStatusTerminal,
			TerminalRecorded: true,
			GrantedAmount:    tomb.GrantedAmount,
			Remaining:        0,
			Reason:           tomb.RejectionReason,
		}
	}

	tomb := &borrowedLoanTombstone{
		LoanID:         loan.LoanID,
		BorrowerNodeID: loan.BorrowerNodeID,
		BorrowerEpoch:  loan.BorrowerEpoch,
		LenderNodeID:   loan.LenderNodeID,
		SourceLeaseID:  loan.SourceLeaseID,
		PolicyVersion:  loan.PolicyVersion,
		WindowStart:    loan.WindowStart,
		WindowEnd:      loan.WindowEnd,
		ExpiresAt:      loan.ExpiresAt,
		GrantedAmount:  loan.GrantedAmount,
	}

	// Validate expiry, policy version, and window match BEFORE allocating any shard bucket entry.
	effectivePolicyVer := cfg.PolicyVersion
	if existingEntry != nil && existingEntry.cfg.PolicyVersion > effectivePolicyVer {
		effectivePolicyVer = existingEntry.cfg.PolicyVersion
	}
	if !now.Before(loan.ExpiresAt) || !now.Before(loan.WindowEnd) {
		tomb.Terminal = true
		tomb.RejectionReason = "LOAN_EXPIRED"
		if !insertBorrowedTombstoneLocked(s, tomb, now, e.maxRetiredPerShard) {
			return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, TerminalRecorded: false, Reason: "TOMBSTONE_CAPACITY_EXCEEDED"}
		}
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, TerminalRecorded: true, Reason: "LOAN_EXPIRED"}
	}
	if effectivePolicyVer > 0 && loan.PolicyVersion > 0 && loan.PolicyVersion < effectivePolicyVer {
		tomb.Terminal = true
		tomb.RejectionReason = "STALE_POLICY_VERSION"
		if !insertBorrowedTombstoneLocked(s, tomb, now, e.maxRetiredPerShard) {
			return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, TerminalRecorded: false, Reason: "TOMBSTONE_CAPACITY_EXCEEDED"}
		}
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, TerminalRecorded: true, Reason: "STALE_POLICY_VERSION"}
	}
	if existingEntry != nil && existingEntry.lease != nil && !existingEntry.lease.WindowStart.IsZero() && !loan.WindowStart.IsZero() &&
		!loan.WindowStart.Equal(existingEntry.lease.WindowStart) {
		tomb.Terminal = true
		tomb.RejectionReason = "WINDOW_MISMATCH"
		if !insertBorrowedTombstoneLocked(s, tomb, now, e.maxRetiredPerShard) {
			return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, TerminalRecorded: false, Reason: "TOMBSTONE_CAPACITY_EXCEEDED"}
		}
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, TerminalRecorded: true, Reason: "WINDOW_MISMATCH"}
	}

	if e.maxRetiredPerShard > 0 && len(s.borrowedTombstones) >= e.maxRetiredPerShard {
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, TerminalRecorded: false, Reason: "TOMBSTONE_CAPACITY_EXCEEDED"}
	}

	entry := e.getOrCreateLocked(s, key, cfg, now)
	if entry == nil {
		tomb.Terminal = true
		tomb.RejectionReason = "SHARD_CAPACITY_EXCEEDED"
		recorded := insertBorrowedTombstoneLocked(s, tomb, now, e.maxRetiredPerShard)
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, TerminalRecorded: recorded, Reason: "SHARD_CAPACITY_EXCEEDED"}
	}

	tomb.Accepted = true
	if !insertBorrowedTombstoneLocked(s, tomb, now, e.maxRetiredPerShard) {
		return ApplyBorrowedLoanResult{Status: ApplyLoanStatusInvalid, GrantedAmount: loan.GrantedAmount, TerminalRecorded: false, Reason: "TOMBSTONE_CAPACITY_EXCEEDED"}
	}
	copyLoan := loan
	copyLoan.Consumed = 0
	copyLoan.Frozen = false
	entry.loans = append(entry.loans, &copyLoan)
	return ApplyBorrowedLoanResult{
		Status:           ApplyLoanStatusApplied,
		Applied:          true,
		TerminalRecorded: true,
		GrantedAmount:    loan.GrantedAmount,
		Remaining:        loan.GrantedAmount,
		Reason:           "APPLIED",
	}
}

// FreezeExpiredLoans freezes expired, exhausted, or superseded borrowed loans so no further requests
// can spend them, permanently updating their LoanID tombstones.
func (e *Engine) FreezeExpiredLoans(key BucketKey) []BorrowedLoan {
	now := e.clock.Now()
	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.entries[key]
	if !ok {
		return nil
	}
	return freezeLoansLocked(s, entry, now)
}

// FreezeAllExpiredLoans iterates all entries safely and freezes expired/drained/superseded loans for reconciliation.
func (e *Engine) FreezeAllExpiredLoans() []struct {
	Key  BucketKey
	Loan BorrowedLoan
} {
	now := e.clock.Now()
	var results []struct {
		Key  BucketKey
		Loan BorrowedLoan
	}
	for i := range e.shards {
		s := &e.shards[i]
		s.mu.Lock()
		for k, entry := range s.entries {
			for _, l := range freezeLoansLocked(s, entry, now) {
				results = append(results, struct {
					Key  BucketKey
					Loan BorrowedLoan
				}{Key: k, Loan: l})
			}
		}
		s.mu.Unlock()
	}
	return results
}

func freezeLoansLocked(s *shard, entry *bucketEntry, now time.Time) []BorrowedLoan {
	var toReturn []BorrowedLoan
	kept := entry.loans[:0]
	for _, loan := range entry.loans {
		supersededPolicy := entry.cfg.PolicyVersion > 0 && loan.PolicyVersion > 0 && loan.PolicyVersion < entry.cfg.PolicyVersion
		windowChanged := entry.lease != nil && !entry.lease.WindowStart.IsZero() && !loan.WindowStart.IsZero() && !loan.WindowStart.Equal(entry.lease.WindowStart)
		if !loan.Frozen && (loan.Remaining() == 0 || !now.Before(loan.ExpiresAt) || !now.Before(loan.WindowEnd) || supersededPolicy || windowChanged) {
			loan.Frozen = true
			if tomb := s.borrowedTombstones[loan.LoanID]; tomb != nil {
				if loan.Consumed > tomb.Consumed {
					tomb.Consumed = loan.Consumed
				}
				tomb.Terminal = true
			}
			toReturn = append(toReturn, *loan)
			continue
		}
		if !loan.Frozen {
			kept = append(kept, loan)
		}
	}
	entry.loans = kept
	return toReturn
}

// CloseLeaseForRelease freezes the local lease and active lent loans prior to ReleaseLease,
// returning settled regular+standby consumption and uncertain loaned-out capacity.
func (e *Engine) CloseLeaseForRelease(key BucketKey, leaseID string) (ReleaseSnapshot, bool) {
	s := e.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok || entry.lease == nil || entry.lease.LeaseID != leaseID {
		return ReleaseSnapshot{}, false
	}
	entry.lease.Closed = true
	var loanedConsumed int64
	var uncertainLoaned int64
	for _, loan := range entry.lease.LentLoans {
		switch loan.State {
		case LoanStateReturnedReconciled:
			loanedConsumed += loan.ConsumedAmount
		case LoanStateReservedGranted, LoanStateActiveGranted:
			loan.State = LoanStateExpiredUncertain
			uncertainLoaned += loan.Amount
		case LoanStateExpiredUncertain:
			uncertainLoaned += loan.Amount
		}
	}
	return ReleaseSnapshot{
		LeaseID:         entry.lease.LeaseID,
		FencingToken:    entry.lease.FencingToken,
		RegularConsumed: entry.lease.Consumed,
		StandbyConsumed: entry.lease.StandbyConsumed,
		LoanedConsumed:  loanedConsumed,
		UncertainLoaned: uncertainLoaned,
		Allocated:       entry.lease.Allocated,
		StandbyTotal:    entry.lease.StandbyAllocated,
	}, true
}

// CleanupIdle removes idle entries whose window/lease has expired and have no active loans.
func (e *Engine) CleanupIdle(idleTTL time.Duration) int {
	now := e.clock.Now()
	removed := 0
	for i := range e.shards {
		s := &e.shards[i]
		s.mu.Lock()
		for k, entry := range s.entries {
			if now.Sub(entry.lastAccess) >= idleTTL &&
				(entry.lease == nil || (entry.lease.Closed && !now.Before(entry.lease.WindowEnd)) || !now.Before(entry.lease.WindowEnd)) &&
				len(entry.loans) == 0 {
				delete(s.entries, k)
				removed++
			}
		}
		pruneLedgerLocked(s, now, e.maxRetiredPerShard)
		pruneBorrowedTombstonesLocked(s, now)
		s.mu.Unlock()
	}
	return removed
}

// ActiveBucketCount returns the current number of cached buckets across all shards.
func (e *Engine) ActiveBucketCount() int {
	total := 0
	for i := range e.shards {
		s := &e.shards[i]
		s.mu.Lock()
		total += len(s.entries)
		s.mu.Unlock()
	}
	return total
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
