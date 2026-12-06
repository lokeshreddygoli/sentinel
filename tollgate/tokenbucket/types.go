package tokenbucket

import "time"

type EnforcementMode string

const (
	ModeStrict    EnforcementMode = "STRICT"
	ModeBounded5  EnforcementMode = "BOUNDED_5"
	ModeBounded20 EnforcementMode = "BOUNDED_20"
)

// BucketKey isolates local rate limits and quota leases per tenant and policy/route.
type BucketKey struct {
	TenantID string
	PolicyID string
	RouteID  string
}

type RateConfig struct {
	RequestsPerSecond  float64
	BurstCapacity      int64
	RequestCost        int64
	EnforcementMode    EnforcementMode
	QuotaLimit         int64
	QuotaWindowSeconds int64
	PolicyVersion      int64
	Enabled            bool
}

type LoanOwnershipState string

const (
	LoanStateReservedGranted    LoanOwnershipState = "RESERVED_GRANTED"
	LoanStateActiveGranted      LoanOwnershipState = "ACTIVE_GRANTED"
	LoanStateReturnedReconciled LoanOwnershipState = "RETURNED_RECONCILED"
	LoanStateExpiredUncertain   LoanOwnershipState = "EXPIRED_UNCERTAIN"
)

// LentLoan tracks an outbound peer loan owned by the lender lease using an explicit state machine.
type LentLoan struct {
	LoanID         string
	SourceLeaseID  string
	BorrowerNodeID string
	BorrowerEpoch  int64
	PolicyVersion  int64
	Amount         int64
	ConsumedAmount int64
	ReturnedUnused int64
	ExpiresAt      time.Time
	State          LoanOwnershipState
}

// LeaseState holds finite authorized capacity issued by Arbiter for one window.
// Regular, standby, and loaned-out capacities are tracked independently and never reset on renewal.
type LeaseState struct {
	LeaseID          string
	PolicyID         string
	PolicyVersion    int64
	FencingToken     int64
	WindowStart      time.Time
	WindowEnd        time.Time
	ExpiresAt        time.Time
	Allocated        int64
	Consumed         int64
	LoanedOut        int64
	StandbyAllocated int64
	StandbyConsumed  int64
	HasPolicyCap     bool
	EffectiveCap     int64
	EnforcementMode  EnforcementMode
	Closed           bool
	LentLoans        map[string]*LentLoan
}

func (l *LeaseState) RegularRemaining(now time.Time) int64 {
	if l.Closed || !now.Before(l.ExpiresAt) || !now.Before(l.WindowEnd) {
		return 0
	}
	effectiveAlloc := l.Allocated
	if l.HasPolicyCap && l.EffectiveCap < effectiveAlloc {
		effectiveAlloc = l.EffectiveCap
	}
	rem := effectiveAlloc - l.Consumed - l.LoanedOut
	if rem < 0 {
		return 0
	}
	return rem
}

func (l *LeaseState) StandbyRemaining(now time.Time, arbiterDown bool) int64 {
	if l.Closed || !arbiterDown || l.EnforcementMode == ModeStrict || !now.Before(l.WindowEnd) {
		return 0
	}
	rem := l.StandbyAllocated - l.StandbyConsumed
	if rem < 0 {
		return 0
	}
	return rem
}

// ReleaseSnapshot captures exact settled and uncertain consumption before releasing a lease.
type ReleaseSnapshot struct {
	LeaseID         string
	FencingToken    int64
	RegularConsumed int64
	StandbyConsumed int64
	LoanedConsumed  int64
	UncertainLoaned int64
	Allocated       int64
	StandbyTotal    int64
}

// BorrowedLoan tracks credits received from a peer gateway under single-owner transfer semantics.
type BorrowedLoan struct {
	LoanID         string
	BorrowerNodeID string
	BorrowerEpoch  int64
	LenderNodeID   string
	SourceLeaseID  string
	PolicyVersion  int64
	WindowStart    time.Time
	WindowEnd      time.Time
	ExpiresAt      time.Time
	GrantedAmount  int64
	Consumed       int64
	Frozen         bool
}

func (b *BorrowedLoan) Remaining() int64 {
	rem := b.GrantedAmount - b.Consumed
	if rem < 0 {
		return 0
	}
	return rem
}

func (b *BorrowedLoan) Available(now time.Time) int64 {
	if b.Frozen || !now.Before(b.ExpiresAt) || !now.Before(b.WindowEnd) {
		return 0
	}
	return b.Remaining()
}

// ApplyLoanStatus classifies the exact outcome of attempting to attach a peer-loaned grant.
type ApplyLoanStatus string

const (
	ApplyLoanStatusApplied          ApplyLoanStatus = "APPLIED"
	ApplyLoanStatusDuplicate        ApplyLoanStatus = "DUPLICATE"
	ApplyLoanStatusDuplicatePartial ApplyLoanStatus = "DUPLICATE_PARTIAL"
	ApplyLoanStatusTerminal         ApplyLoanStatus = "TERMINAL"
	ApplyLoanStatusInvalid          ApplyLoanStatus = "INVALID"
)

// ApplyBorrowedLoanResult describes whether a borrowed grant was applied or why it was rejected,
// preventing duplicate deliveries from mistakenly returning previously consumed or active quota.
type ApplyBorrowedLoanResult struct {
	Status           ApplyLoanStatus
	Applied          bool
	AcceptedBefore   bool
	TerminalRecorded bool
	Consumed         int64
	GrantedAmount    int64
	Remaining        int64
	Reason           string
}

type DenyReason string

const (
	DenyNone             DenyReason = ""
	DenyPolicyDisabled   DenyReason = "POLICY_DISABLED"
	DenyRateExceeded     DenyReason = "RATE_LIMIT_EXCEEDED"
	DenyQuotaExhausted   DenyReason = "QUOTA_LEASE_EXHAUSTED"
	DenyInvalidCost      DenyReason = "INVALID_COST"
	DenyCapacityExceeded DenyReason = "CAPACITY_EXCEEDED"
)

type Decision struct {
	Allowed        bool
	DenyReason     DenyReason
	RemainingRate  int64
	RemainingQuota int64
	QuotaLimit     int64
	ResetAt        time.Time
	RetryAfter     time.Duration
	LeaseID        string
	UsedLoanID     string
	UsedLoanIDs    []string
	RegularUsed    int64
	StandbyUsed    int64
	BorrowedUsed   int64
	UsedStandby    bool
	NeedRenewal    bool
}
