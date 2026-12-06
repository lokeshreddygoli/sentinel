package tokenbucket

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAllowRateAndBurstReplenishment(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk))
	key := BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"}
	cfg := RateConfig{
		RequestsPerSecond:  10,
		BurstCapacity:      5,
		RequestCost:        1,
		EnforcementMode:    ModeStrict,
		QuotaLimit:         100,
		QuotaWindowSeconds: 60,
		PolicyVersion:      1,
		Enabled:            true,
	}
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID:         "lease-1",
		PolicyID:        "p1",
		PolicyVersion:   1,
		FencingToken:    1,
		WindowStart:     clk.Now(),
		WindowEnd:       clk.Now().Add(60 * time.Second),
		ExpiresAt:       clk.Now().Add(30 * time.Second),
		Allocated:       100,
		EnforcementMode: ModeStrict,
	})

	for i := 0; i < 5; i++ {
		d := eng.Allow(key, cfg, 1)
		if !d.Allowed {
			t.Fatalf("expected burst request %d to be allowed, denied: %s", i, d.DenyReason)
		}
	}
	d := eng.Allow(key, cfg, 1)
	if d.Allowed || d.DenyReason != DenyRateExceeded {
		t.Fatalf("expected 6th immediate request to hit rate limit, got allowed=%v reason=%s", d.Allowed, d.DenyReason)
	}

	clk.Advance(200 * time.Millisecond)
	for i := 0; i < 2; i++ {
		if !eng.Allow(key, cfg, 1).Allowed {
			t.Fatalf("expected replenished request %d to succeed", i)
		}
	}
	if eng.Allow(key, cfg, 1).Allowed {
		t.Fatalf("expected 3rd request after 200ms to be denied")
	}
}

func TestReplenishmentNeverMintsGlobalQuota(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk))
	key := BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"}
	cfg := RateConfig{
		RequestsPerSecond:  100,
		BurstCapacity:      10,
		RequestCost:        1,
		EnforcementMode:    ModeStrict,
		QuotaLimit:         7,
		QuotaWindowSeconds: 60,
		PolicyVersion:      1,
		Enabled:            true,
	}
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID:         "lease-1",
		PolicyID:        "p1",
		PolicyVersion:   1,
		FencingToken:    1,
		WindowStart:     clk.Now(),
		WindowEnd:       clk.Now().Add(60 * time.Second),
		ExpiresAt:       clk.Now().Add(30 * time.Second),
		Allocated:       7,
		EnforcementMode: ModeStrict,
	})

	allowedCount := 0
	for i := 0; i < 20; i++ {
		if eng.Allow(key, cfg, 1).Allowed {
			allowedCount++
		}
		clk.Advance(500 * time.Millisecond)
	}
	if allowedCount != 7 {
		t.Fatalf("expected exact lease cap 7 even after rate replenishment, got %d", allowedCount)
	}
}

func TestRateDeniedDoesNotConsumeQuota(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk))
	key := BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"}
	cfg := RateConfig{
		RequestsPerSecond:  1,
		BurstCapacity:      1,
		RequestCost:        1,
		EnforcementMode:    ModeStrict,
		QuotaLimit:         5,
		QuotaWindowSeconds: 60,
		PolicyVersion:      1,
		Enabled:            true,
	}
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID:         "lease-1",
		PolicyID:        "p1",
		PolicyVersion:   1,
		FencingToken:    1,
		WindowStart:     clk.Now(),
		WindowEnd:       clk.Now().Add(60 * time.Second),
		ExpiresAt:       clk.Now().Add(30 * time.Second),
		Allocated:       5,
		EnforcementMode: ModeStrict,
	})

	if !eng.Allow(key, cfg, 1).Allowed {
		t.Fatal("first request should succeed")
	}
	for i := 0; i < 10; i++ {
		d := eng.Allow(key, cfg, 1)
		if d.Allowed || d.DenyReason != DenyRateExceeded {
			t.Fatalf("expected rate exceed, got %v %s", d.Allowed, d.DenyReason)
		}
	}
	snap, _ := eng.GetLeaseSnapshot(key)
	if snap.Consumed != 1 {
		t.Fatalf("expected consumed=1, got %d", snap.Consumed)
	}
}

// Regression test for Defects 1 & 2:
// Standby consumption must be tracked independently and NEVER restored when UpsertLease replays/renews StandbyAllocated.
func TestStandbyConsumptionNotRestoredOnLeaseUpdate(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk))
	bKey := BucketKey{TenantID: "t1", PolicyID: "p-b5", RouteID: "r2"}
	bCfg := RateConfig{RequestsPerSecond: 100, BurstCapacity: 100, RequestCost: 1, EnforcementMode: ModeBounded5, QuotaLimit: 100, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}
	wStart := clk.Now()
	eng.UpsertLease(bKey, bCfg, LeaseState{
		LeaseID: "l-b5", PolicyID: "p-b5", PolicyVersion: 1, FencingToken: 1,
		WindowStart: wStart, WindowEnd: wStart.Add(60 * time.Second), ExpiresAt: wStart.Add(10 * time.Second),
		Allocated: 1, StandbyAllocated: 4, EnforcementMode: ModeBounded5,
	})

	eng.SetArbiterDegraded(true)
	// First request consumes regular (1), next 2 consume standby (2 out of 4).
	for i := 0; i < 3; i++ {
		d := eng.Allow(bKey, bCfg, 1)
		if !d.Allowed {
			t.Fatalf("expected request %d allowed, got %s", i, d.DenyReason)
		}
	}

	snap, _ := eng.GetLeaseSnapshot(bKey)
	if snap.Consumed != 1 || snap.StandbyConsumed != 2 {
		t.Fatalf("expected regular=1 standby=2, got regular=%d standby=%d", snap.Consumed, snap.StandbyConsumed)
	}

	// Simulate lease renewal returning the same StandbyAllocated=4 from Arbiter.
	eng.UpsertLease(bKey, bCfg, LeaseState{
		LeaseID: "l-b5", PolicyID: "p-b5", PolicyVersion: 1, FencingToken: 1,
		WindowStart: wStart, WindowEnd: wStart.Add(60 * time.Second), ExpiresAt: wStart.Add(40 * time.Second),
		Allocated: 1, StandbyAllocated: 4, EnforcementMode: ModeBounded5,
	})

	// Only 2 standby credits remain (4 - 2), NOT 4!
	allowedAfterRenew := 0
	for i := 0; i < 5; i++ {
		if eng.Allow(bKey, bCfg, 1).Allowed {
			allowedAfterRenew++
		}
	}
	if allowedAfterRenew != 2 {
		t.Fatalf("defect 1 regression: expected 2 remaining standby tokens after renewal, got %d", allowedAfterRenew)
	}
	rel, ok := eng.CloseLeaseForRelease(bKey, "l-b5")
	if !ok || rel.RegularConsumed != 1 || rel.StandbyConsumed != 4 {
		t.Fatalf("expected release snapshot regular=1 standby=4, got %+v", rel)
	}
}

// Regression test for Defect 3 & 4:
// Downward policy reductions must enforce the tighter limit immediately WITHOUT decreasing Consumed.
func TestPolicyReductionDoesNotDecreaseHistoricalConsumed(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk))
	key := BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"}
	cfg := RateConfig{RequestsPerSecond: 100, BurstCapacity: 100, RequestCost: 1, EnforcementMode: ModeBounded5, QuotaLimit: 50, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID: "l1", PolicyID: "p1", PolicyVersion: 1, FencingToken: 1,
		WindowStart: clk.Now(), WindowEnd: clk.Now().Add(60 * time.Second), ExpiresAt: clk.Now().Add(30 * time.Second),
		Allocated: 50, StandbyAllocated: 2, EnforcementMode: ModeBounded5,
	})

	// Spend 30 tokens under version 1
	for i := 0; i < 30; i++ {
		if !eng.Allow(key, cfg, 1).Allowed {
			t.Fatalf("request %d failed", i)
		}
	}

	// Admin reduces quotaLimit from 50 -> 10 and switches BOUNDED_5 -> STRICT at version 2
	cfg2 := cfg
	cfg2.PolicyVersion = 2
	cfg2.QuotaLimit = 10
	cfg2.EnforcementMode = ModeStrict
	eng.SetArbiterDegraded(true)

	if d := eng.Allow(key, cfg2, 1); d.Allowed {
		t.Fatalf("expected immediate rejection after quota reduction below consumed and switch to STRICT")
	}

	snap, _ := eng.GetLeaseSnapshot(key)
	if snap.Consumed != 30 {
		t.Fatalf("defect 3 regression: historical Consumed must remain 30, got %d", snap.Consumed)
	}
	if snap.Allocated != 50 {
		t.Fatalf("Allocated must remain 50 for accurate reconciliation, got %d", snap.Allocated)
	}

	// Stale version 1 config must not revert version 2 cap
	if d := eng.Allow(key, cfg, 1); d.Allowed {
		t.Fatalf("stale policy version 1 config must be ignored after version 2")
	}
}

// Regression test for Defects 7 & 8:
// Duplicate peer loan return must be idempotent, expired loan never auto-reclaimed, and CloseLeaseForRelease accounts for unreturned loans.
func TestLoanStateMachineDuplicateReturnAndReleaseAccounting(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk))
	key := BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"}
	cfg := RateConfig{RequestsPerSecond: 100, BurstCapacity: 100, RequestCost: 1, EnforcementMode: ModeStrict, QuotaLimit: 20, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}
	wStart := clk.Now()
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID: "l1", PolicyID: "p1", PolicyVersion: 1, FencingToken: 1,
		WindowStart: wStart, WindowEnd: wStart.Add(60 * time.Second), ExpiresAt: wStart.Add(30 * time.Second),
		Allocated: 10, EnforcementMode: ModeStrict,
	})

	// Reserve loan-1 (4 tokens) and loan-2 (2 tokens). Idempotent duplicate reserve with loan-1 must not reserve twice.
	_, _, ok := eng.ReserveForLoan(key, "loan-1", "gw-2", wStart, 1, 4, wStart.Add(15*time.Second))
	if !ok {
		t.Fatal("expected reserve loan-1 to succeed")
	}
	_, _, okDup := eng.ReserveForLoan(key, "loan-1", "gw-2", wStart, 1, 4, wStart.Add(15*time.Second))
	if !okDup {
		t.Fatal("expected duplicate loan-1 reserve to be idempotent")
	}
	_, _, ok2 := eng.ReserveForLoan(key, "loan-2", "gw-3", wStart, 1, 2, wStart.Add(15*time.Second))
	if !ok2 {
		t.Fatal("expected reserve loan-2 to succeed")
	}

	// Lender can only spend 4 locally (10 - 4 - 2)
	allowed := 0
	for i := 0; i < 10; i++ {
		if eng.Allow(key, cfg, 1).Allowed {
			allowed++
		}
	}
	if allowed != 4 {
		t.Fatalf("expected lender to spend 4 after lending 6, got %d", allowed)
	}

	// Return loan-1 with 3 unused, twice -> second return MUST NOT credit LoanedOut again!
	rec1, dup1, ret1, _, reason1 := eng.ReconcileReturnedLoan(key, "loan-1", "l1", 1, 3)
	if !rec1 || dup1 || ret1 != 3 {
		t.Fatalf("first return failed: rec=%v dup=%v ret=%d reason=%s", rec1, dup1, ret1, reason1)
	}
	rec2, dup2, ret2, _, _ := eng.ReconcileReturnedLoan(key, "loan-1", "l1", 1, 3)
	if !rec2 || !dup2 || ret2 != 3 {
		t.Fatalf("defect 7 regression: duplicate return must be idempotent, got rec=%v dup=%v ret=%d", rec2, dup2, ret2)
	}

	// CloseLeaseForRelease while loan-2 (2 tokens) is still unreturned -> RegularConsumed=4, LoanedConsumed=1 (from loan-1), UncertainLoaned=2
	rel, okRel := eng.CloseLeaseForRelease(key, "l1")
	if !okRel || rel.RegularConsumed != 4 || rel.LoanedConsumed != 1 || rel.UncertainLoaned != 2 {
		t.Fatalf("defect 8 regression: expected regular=4 loanedConsumed=1 uncertainLoaned=2, got %+v", rel)
	}
}

// Regression test for Defect 9:
// Bucket eviction pressure & stale/replayed lease updates must NEVER restore consumed capacity.
func TestEvictionAndStaleUpsertNeverRestoreConsumedCapacity(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk), WithMaxBucketsPerShard(1))
	wStart := clk.Now()
	cfg := RateConfig{RequestsPerSecond: 100, BurstCapacity: 100, RequestCost: 1, EnforcementMode: ModeStrict, QuotaLimit: 5, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}

	// Find two keys that hash to the SAME shard so maxPerShard=1 triggers eviction logic.
	k1 := BucketKey{TenantID: "t1", PolicyID: "p1", RouteID: "r1"}
	var k2 BucketKey
	for i := 0; i < 500; i++ {
		cand := BucketKey{TenantID: "t2", PolicyID: "p2", RouteID: string(rune('a' + i))}
		if eng.shardFor(cand) == eng.shardFor(k1) {
			k2 = cand
			break
		}
	}

	eng.UpsertLease(k1, cfg, LeaseState{
		LeaseID: "lease-k1", PolicyID: "p1", PolicyVersion: 1, FencingToken: 5,
		WindowStart: wStart, WindowEnd: wStart.Add(60 * time.Second), ExpiresAt: wStart.Add(30 * time.Second),
		Allocated: 5, EnforcementMode: ModeStrict,
	})
	// Exhaust k1 completely
	for i := 0; i < 5; i++ {
		if !eng.Allow(k1, cfg, 1).Allowed {
			t.Fatalf("request %d failed", i)
		}
	}

	// Trigger pressure in same shard via k2 -> active window k1 MUST NOT be evicted!
	eng.UpsertLease(k2, cfg, LeaseState{
		LeaseID: "lease-k2", PolicyID: "p2", PolicyVersion: 1, FencingToken: 1,
		WindowStart: wStart, WindowEnd: wStart.Add(60 * time.Second), ExpiresAt: wStart.Add(30 * time.Second),
		Allocated: 5, EnforcementMode: ModeStrict,
	})

	// Replay same LeaseID or stale older FencingToken -> k1 must remain exhausted!
	eng.UpsertLease(k1, cfg, LeaseState{
		LeaseID: "lease-k1", PolicyID: "p1", PolicyVersion: 1, FencingToken: 5,
		WindowStart: wStart, WindowEnd: wStart.Add(60 * time.Second), ExpiresAt: wStart.Add(30 * time.Second),
		Allocated: 5, EnforcementMode: ModeStrict,
	})
	eng.UpsertLease(k1, cfg, LeaseState{
		LeaseID: "lease-k1-old", PolicyID: "p1", PolicyVersion: 1, FencingToken: 4,
		WindowStart: wStart, WindowEnd: wStart.Add(60 * time.Second), ExpiresAt: wStart.Add(30 * time.Second),
		Allocated: 5, EnforcementMode: ModeStrict,
	})
	if eng.Allow(k1, cfg, 1).Allowed {
		t.Fatal("defect 9 regression: exhausted lease capacity was restored after eviction pressure or stale upsert")
	}
}

func TestConcurrentAllowSafetyUnderRace(t *testing.T) {
	eng := NewEngine()
	key := BucketKey{TenantID: "t-conc", PolicyID: "p-conc", RouteID: "r-conc"}
	cfg := RateConfig{RequestsPerSecond: 100000, BurstCapacity: 500, RequestCost: 1, EnforcementMode: ModeStrict, QuotaLimit: 250, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}
	now := time.Now().UTC()
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID: "l-conc", PolicyID: "p-conc", PolicyVersion: 1, FencingToken: 1,
		WindowStart: now, WindowEnd: now.Add(60 * time.Second), ExpiresAt: now.Add(30 * time.Second),
		Allocated: 250, EnforcementMode: ModeStrict,
	})

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if eng.Allow(key, cfg, 1).Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if allowed.Load() != 250 {
		t.Fatalf("strict quota invariant violated: expected exact 250 allowed across 1600 concurrent calls, got %d", allowed.Load())
	}
}

func TestCleanupIdleAndExpiredStandby(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk))
	strictKey := BucketKey{TenantID: "t1", PolicyID: "p-strict", RouteID: "r1"}
	strictCfg := RateConfig{RequestsPerSecond: 100, BurstCapacity: 100, RequestCost: 1, EnforcementMode: ModeStrict, QuotaLimit: 10, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}
	eng.UpsertLease(strictKey, strictCfg, LeaseState{
		LeaseID: "l-strict", PolicyID: "p-strict", PolicyVersion: 1, FencingToken: 1,
		WindowStart: clk.Now(), WindowEnd: clk.Now().Add(60 * time.Second), ExpiresAt: clk.Now().Add(10 * time.Second),
		Allocated: 5, StandbyAllocated: 5, EnforcementMode: ModeStrict,
	})
	eng.SetArbiterDegraded(true)
	clk.Advance(11 * time.Second)
	if eng.Allow(strictKey, strictCfg, 1).Allowed {
		t.Fatal("strict mode must reject after lease expiry even with degraded arbiter")
	}

	clk.Advance(2 * time.Minute)
	removed := eng.CleanupIdle(1 * time.Minute)
	if removed != 1 || eng.ActiveBucketCount() != 0 {
		t.Fatalf("expected 1 expired idle bucket cleaned up, removed=%d active=%d", removed, eng.ActiveBucketCount())
	}
}

func FuzzAllowDoesNotPanicOrExceedAllocated(f *testing.F) {
	f.Add(10.0, int64(5), int64(1), int64(10))
	f.Add(0.5, int64(100), int64(3), int64(50))
	f.Fuzz(func(t *testing.T, rps float64, burst int64, cost int64, allocated int64) {
		if burst <= 0 || burst > 10000 || rps <= 0 || rps > 100000 || allocated < 0 || allocated > 10000 {
			return
		}
		clk := NewFakeClock(time.Unix(1700000000, 0).UTC())
		eng := NewEngine(WithClock(clk))
		key := BucketKey{TenantID: "fuzz", PolicyID: "p", RouteID: "r"}
		cfg := RateConfig{RequestsPerSecond: rps, BurstCapacity: burst, RequestCost: 1, EnforcementMode: ModeStrict, QuotaLimit: allocated, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}
		eng.UpsertLease(key, cfg, LeaseState{
			LeaseID: "lf", PolicyID: "p", PolicyVersion: 1, FencingToken: 1,
			WindowStart: clk.Now(), WindowEnd: clk.Now().Add(60 * time.Second), ExpiresAt: clk.Now().Add(30 * time.Second),
			Allocated: allocated, EnforcementMode: ModeStrict,
		})
		var spent int64
		for i := 0; i < 20; i++ {
			d := eng.Allow(key, cfg, cost)
			if d.Allowed {
				c := cost
				if c <= 0 {
					c = 1
				}
				spent += c
			}
			clk.Advance(100 * time.Millisecond)
		}
		if spent > allocated {
			t.Fatalf("overspent: spent=%d > allocated=%d", spent, allocated)
		}
	})
}

func BenchmarkEngineAllowParallel(b *testing.B) {
	eng := NewEngine()
	now := time.Now().UTC()
	cfg := RateConfig{RequestsPerSecond: 1_000_000, BurstCapacity: 1_000_000_000, RequestCost: 1, EnforcementMode: ModeStrict, QuotaLimit: 1_000_000_000, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}
	key := BucketKey{TenantID: "bench", PolicyID: "p", RouteID: "r"}
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID: "lb", PolicyID: "p", PolicyVersion: 1, FencingToken: 1,
		WindowStart: now, WindowEnd: now.Add(time.Hour), ExpiresAt: now.Add(time.Hour),
		Allocated: 1_000_000_000, EnforcementMode: ModeStrict,
	})
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			eng.Allow(key, cfg, 1)
		}
	})
}

func TestBorrowedLoanReplayPreventedAfterExhaustionExpiryOrPolicyChange(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 5, 16, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk), WithNodeIdentity("gw-2", 3))
	key := BucketKey{TenantID: "t-replay", PolicyID: "p-replay", RouteID: "r-replay"}
	cfg := RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1,
		EnforcementMode: ModeStrict, QuotaLimit: 50, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true,
	}

	loan := BorrowedLoan{
		LoanID: "loan-immutable-1", BorrowerNodeID: "gw-2", BorrowerEpoch: 3,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-src-1", PolicyVersion: 1,
		WindowStart: clk.Now(), WindowEnd: clk.Now().Add(time.Minute),
		ExpiresAt: clk.Now().Add(15 * time.Second), GrantedAmount: 2,
	}
	if !eng.ApplyBorrowedLoan(key, cfg, loan).Applied {
		t.Fatal("expected initial ApplyBorrowedLoan to succeed")
	}
	// Wrong borrower identity / epoch must be rejected without mutating credits.
	if res := eng.ApplyBorrowedLoan(key, cfg, BorrowedLoan{
		LoanID: "loan-wrong-node", BorrowerNodeID: "gw-999", BorrowerEpoch: 3,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-src-1", PolicyVersion: 1,
		WindowStart: clk.Now(), WindowEnd: clk.Now().Add(time.Minute),
		ExpiresAt: clk.Now().Add(15 * time.Second), GrantedAmount: 2,
	}); res.Applied || res.Status != ApplyLoanStatusInvalid || res.Reason != "BORROWER_NODE_MISMATCH" {
		t.Fatalf("expected BORROWER_NODE_MISMATCH invalid result, got %+v", res)
	}
	if res := eng.ApplyBorrowedLoan(key, cfg, BorrowedLoan{
		LoanID: "loan-stale-epoch", BorrowerNodeID: "gw-2", BorrowerEpoch: 2,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-src-1", PolicyVersion: 1,
		WindowStart: clk.Now(), WindowEnd: clk.Now().Add(time.Minute),
		ExpiresAt: clk.Now().Add(15 * time.Second), GrantedAmount: 2,
	}); res.Applied || res.Status != ApplyLoanStatusInvalid || res.Reason != "BORROWER_EPOCH_MISMATCH" {
		t.Fatalf("expected BORROWER_EPOCH_MISMATCH invalid result, got %+v", res)
	}

	// Exhaust the 2 borrowed credits & freeze/remove from entry.loans.
	for i := 0; i < 2; i++ {
		if d := eng.Allow(key, cfg, 1); !d.Allowed || d.BorrowedUsed != 1 {
			t.Fatalf("expected borrowed request %d allowed, got %+v", i, d)
		}
	}
	frozen := eng.FreezeExpiredLoans(key)
	if len(frozen) != 1 || frozen[0].Consumed != 2 {
		t.Fatalf("expected exhausted loan frozen cleanly, got %+v", frozen)
	}

	// Replay after removal must be rejected by immutable LoanID tombstone!
	if res := eng.ApplyBorrowedLoan(key, cfg, loan); res.Applied || res.Status != ApplyLoanStatusTerminal || !res.AcceptedBefore || res.Consumed != 2 {
		t.Fatalf("replayed exhausted LoanID should return terminal outcome, got %+v", res)
	}
	if d := eng.Allow(key, cfg, 1); d.Allowed {
		t.Fatalf("replayed loan must not mint extra quota, got %+v", d)
	}

	// Verify policy version upgrade to v2 immediately stops spending v1 borrowed loans.
	loanV1 := BorrowedLoan{
		LoanID: "loan-v1-stale", BorrowerNodeID: "gw-2", BorrowerEpoch: 3,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-src-1", PolicyVersion: 1,
		WindowStart: clk.Now(), WindowEnd: clk.Now().Add(time.Minute),
		ExpiresAt: clk.Now().Add(15 * time.Second), GrantedAmount: 5,
	}
	if !eng.ApplyBorrowedLoan(key, cfg, loanV1).Applied {
		t.Fatal("expected valid v1 loan before upgrade")
	}
	cfgV2 := cfg
	cfgV2.PolicyVersion = 2
	eng.ApplyPolicy(key, cfgV2)
	if d := eng.Allow(key, cfgV2, 1); d.Allowed {
		t.Fatalf("stale v1 borrowed loan must not spend under v2 policy, got %+v", d)
	}
	if got := eng.FreezeExpiredLoans(key); len(got) != 1 || got[0].LoanID != "loan-v1-stale" {
		t.Fatalf("expected superseded v1 loan frozen on policy upgrade, got %+v", got)
	}
	// Late replay of v1 loan under v2 policy must also fail.
	if res := eng.ApplyBorrowedLoan(key, cfgV2, BorrowedLoan{
		LoanID: "loan-v1-late", BorrowerNodeID: "gw-2", BorrowerEpoch: 3,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-src-1", PolicyVersion: 1,
		WindowStart: clk.Now(), WindowEnd: clk.Now().Add(time.Minute),
		ExpiresAt: clk.Now().Add(15 * time.Second), GrantedAmount: 5,
	}); res.Applied || res.Status != ApplyLoanStatusInvalid || res.Reason != "STALE_POLICY_VERSION" {
		t.Fatalf("stale v1 loan replay must be rejected under v2 policy, got %+v", res)
	}
}

func TestReserveAckAndReturnEnforceOwnershipAndEpoch(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 5, 16, 10, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk))
	key := BucketKey{TenantID: "t-own", PolicyID: "p-own", RouteID: "r-own"}
	cfg := RateConfig{RequestsPerSecond: 1000, BurstCapacity: 50, RequestCost: 1, EnforcementMode: ModeStrict, QuotaLimit: 20, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}
	wStart := clk.Now()
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID: "lease-own", PolicyID: "p-own", PolicyVersion: 1, FencingToken: 1,
		WindowStart: wStart, WindowEnd: wStart.Add(time.Minute), ExpiresAt: wStart.Add(30 * time.Second),
		Allocated: 10, EnforcementMode: ModeStrict,
	})

	if _, _, ok := eng.ReserveForLoanWithEpoch(key, "loan-owned", "gw-2", 7, wStart, 1, 4, wStart.Add(15*time.Second)); !ok {
		t.Fatal("expected reservation to succeed")
	}
	// Replay of same LoanID with different borrower must be rejected.
	if _, _, ok := eng.ReserveForLoanWithEpoch(key, "loan-owned", "gw-3", 7, wStart, 1, 4, wStart.Add(15*time.Second)); ok {
		t.Fatal("duplicate ReserveForLoanWithEpoch with mismatched borrower must fail")
	}
	// Impersonation ack by wrong node or wrong epoch must fail.
	if eng.AckLentLoanForBorrower(key, "loan-owned", "gw-3", 7) {
		t.Fatal("AckLentLoanForBorrower should reject wrong borrower identity")
	}
	if eng.AckLentLoanForBorrower(key, "loan-owned", "gw-2", 99) {
		t.Fatal("AckLentLoanForBorrower should reject wrong borrower epoch")
	}
	if !eng.AckLentLoanForBorrower(key, "loan-owned", "gw-2", 7) {
		t.Fatal("expected legitimate borrower ack to succeed")
	}
	// Impersonated ReturnLoan must be rejected even on wrong borrower / wrong epoch.
	if rec, _, _, _, reason := eng.ReconcileReturnedLoanForBorrower(key, "loan-owned", "lease-own", "gw-3", 7, 1, 3); rec || reason != "BORROWER_IDENTITY_MISMATCH" {
		t.Fatalf("expected BORROWER_IDENTITY_MISMATCH, got rec=%v reason=%s", rec, reason)
	}
	if rec, _, _, _, reason := eng.ReconcileReturnedLoanForBorrower(key, "loan-owned", "lease-own", "gw-2", 9, 1, 3); rec || reason != "BORROWER_EPOCH_MISMATCH" {
		t.Fatalf("expected BORROWER_EPOCH_MISMATCH, got rec=%v reason=%s", rec, reason)
	}
	if rec, dup, ret, _, reason := eng.ReconcileReturnedLoanForBorrower(key, "loan-owned", "lease-own", "gw-2", 7, 1, 3); !rec || dup || ret != 3 {
		t.Fatalf("expected legitimate return ok, got rec=%v dup=%v ret=%d reason=%s", rec, dup, ret, reason)
	}
}

func TestHardShardMemoryBoundRefusesEvictingActiveAccounting(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 5, 16, 20, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk), WithMaxBucketsPerShard(1))
	cfg := RateConfig{RequestsPerSecond: 1000, BurstCapacity: 50, RequestCost: 1, EnforcementMode: ModeStrict, QuotaLimit: 10, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true}
	wStart := clk.Now()

	k1 := BucketKey{TenantID: "t-1", PolicyID: "p-1", RouteID: "r-1"}
	sh1 := eng.shardFor(k1)
	var k2 BucketKey
	for i := 0; i < 5000; i++ {
		cand := BucketKey{TenantID: fmt.Sprintf("t-cand-%d", i), PolicyID: "p-1", RouteID: "r-1"}
		if eng.shardFor(cand) == sh1 {
			k2 = cand
			break
		}
	}
	if k2.TenantID == "" {
		t.Fatal("failed to find colliding key on shard")
	}

	eng.UpsertLease(k1, cfg, LeaseState{
		LeaseID: "lease-active-bound", PolicyID: "p-1", PolicyVersion: 1, FencingToken: 1,
		WindowStart: wStart, WindowEnd: wStart.Add(time.Minute), ExpiresAt: wStart.Add(30 * time.Second),
		Allocated: 10, EnforcementMode: ModeStrict,
	})
	if d := eng.Allow(k1, cfg, 1); !d.Allowed {
		t.Fatalf("expected k1 allowed, got %+v", d)
	}

	// k2 lands in the same full shard holding active accounting for k1 -> must fail safely without evicting k1!
	d2 := eng.Allow(k2, cfg, 1)
	if d2.Allowed || d2.DenyReason != DenyCapacityExceeded {
		t.Fatalf("expected DenyCapacityExceeded when shard holds non-evictable active lease, got %+v", d2)
	}
	snap, ok := eng.GetLeaseSnapshot(k1)
	if !ok || snap.Consumed != 1 {
		t.Fatalf("expected active k1 lease and Consumed=1 preserved untouched, ok=%v snap=%+v", ok, snap)
	}
}

func TestApplyBorrowedLoanDuplicatePartialCompletePolicyChangeAndRestart(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 5, 17, 0, 0, 0, time.UTC))
	eng := NewEngine(WithClock(clk), WithNodeIdentity("gw-2", 3))
	key := BucketKey{TenantID: "t-dup", PolicyID: "p-dup", RouteID: "r-dup"}
	cfg := RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1,
		EnforcementMode: ModeStrict, QuotaLimit: 50, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true,
	}
	wStart := clk.Now()
	loan := BorrowedLoan{
		LoanID: "loan-dup-1", BorrowerNodeID: "gw-2", BorrowerEpoch: 3,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-src-dup", PolicyVersion: 1,
		WindowStart: wStart, WindowEnd: wStart.Add(time.Minute),
		ExpiresAt: wStart.Add(20 * time.Second), GrantedAmount: 5,
	}

	// 1. First apply succeeds cleanly.
	r1 := eng.ApplyBorrowedLoan(key, cfg, loan)
	if !r1.Applied || r1.Status != ApplyLoanStatusApplied || r1.AcceptedBefore || r1.Consumed != 0 || r1.GrantedAmount != 5 {
		t.Fatalf("unexpected initial ApplyBorrowedLoan outcome: %+v", r1)
	}

	// 2. Duplicate delivery while active & untouched must report DUPLICATE, never double-grant.
	r2 := eng.ApplyBorrowedLoan(key, cfg, loan)
	if r2.Applied || r2.Status != ApplyLoanStatusDuplicate || !r2.AcceptedBefore || r2.Consumed != 0 {
		t.Fatalf("expected DUPLICATE for untouched active loan, got %+v", r2)
	}

	// 3. Consume 2 units partially; duplicate must report DUPLICATE_PARTIAL with Consumed=2.
	for i := 0; i < 2; i++ {
		if d := eng.Allow(key, cfg, 1); !d.Allowed || d.BorrowedUsed != 1 {
			t.Fatalf("expected partial allow %d, got %+v", i, d)
		}
	}
	r3 := eng.ApplyBorrowedLoan(key, cfg, loan)
	if r3.Applied || r3.Status != ApplyLoanStatusDuplicatePartial || !r3.AcceptedBefore || r3.Consumed != 2 || r3.GrantedAmount != 5 {
		t.Fatalf("expected DUPLICATE_PARTIAL (Consumed=2/5), got %+v", r3)
	}

	// 4. Consume remaining 3 units; duplicate after complete consumption (even pre-Freeze) -> TERMINAL.
	for i := 0; i < 3; i++ {
		if d := eng.Allow(key, cfg, 1); !d.Allowed || d.BorrowedUsed != 1 {
			t.Fatalf("expected allow %d before exhaustion, got %+v", i, d)
		}
	}
	if d := eng.Allow(key, cfg, 1); d.Allowed {
		t.Fatalf("expected 6th request denied (exact granted=5 conservation), got %+v", d)
	}
	r4 := eng.ApplyBorrowedLoan(key, cfg, loan)
	if r4.Applied || r4.Status != ApplyLoanStatusTerminal || !r4.AcceptedBefore || r4.Consumed != 5 {
		t.Fatalf("expected TERMINAL after full consumption, got %+v", r4)
	}
	eng.FreezeExpiredLoans(key)
	r5 := eng.ApplyBorrowedLoan(key, cfg, loan)
	if r5.Applied || r5.Status != ApplyLoanStatusTerminal || !r5.AcceptedBefore || r5.Consumed != 5 {
		t.Fatalf("expected TERMINAL after freeze, got %+v", r5)
	}

	// 5. Partial consumption followed by policy version transition -> TERMINAL preserving Consumed=1.
	loanTrans := BorrowedLoan{
		LoanID: "loan-dup-trans", BorrowerNodeID: "gw-2", BorrowerEpoch: 3,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-src-dup", PolicyVersion: 1,
		WindowStart: wStart, WindowEnd: wStart.Add(time.Minute),
		ExpiresAt: wStart.Add(20 * time.Second), GrantedAmount: 4,
	}
	if res := eng.ApplyBorrowedLoan(key, cfg, loanTrans); !res.Applied {
		t.Fatalf("expected transition test loan applied, got %+v", res)
	}
	if d := eng.Allow(key, cfg, 1); !d.Allowed || d.BorrowedUsed != 1 {
		t.Fatalf("expected 1 credit spent on transition loan, got %+v", d)
	}
	cfgV2 := cfg
	cfgV2.PolicyVersion = 2
	eng.ApplyPolicy(key, cfgV2)
	rTrans := eng.ApplyBorrowedLoan(key, cfgV2, loanTrans)
	if rTrans.Applied || rTrans.Status != ApplyLoanStatusTerminal || !rTrans.AcceptedBefore || rTrans.Consumed != 1 {
		t.Fatalf("expected TERMINAL (AcceptedBefore=true, Consumed=1) after policy upgrade, got %+v", rTrans)
	}

	// 6. Restart with bumped epoch (4): replaying old epoch-3 grant must fail cleanly as INVALID epoch mismatch.
	restartedEng := NewEngine(WithClock(clk), WithNodeIdentity("gw-2", 4))
	rRestart := restartedEng.ApplyBorrowedLoan(key, cfg, loanTrans)
	if rRestart.Applied || rRestart.Status != ApplyLoanStatusInvalid || rRestart.AcceptedBefore || rRestart.Reason != "BORROWER_EPOCH_MISMATCH" {
		t.Fatalf("expected BORROWER_EPOCH_MISMATCH after restart, got %+v", rRestart)
	}
}

func TestExpiredAndStaleTombstoneInsertionRespectsHardCapacityAndRetentionBounds(t *testing.T) {
	wStart := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	wEnd := wStart.Add(time.Minute)
	clk := NewFakeClock(wStart.Add(5 * time.Second))
	eng := NewEngine(
		WithClock(clk),
		WithNodeIdentity("gw-2", 1),
		WithMaxRetiredPerShard(2),
		WithMaxBucketsPerShard(4),
	)
	key := BucketKey{TenantID: "t-cap", PolicyID: "p-cap", RouteID: "r-cap"}
	cfg := RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1,
		EnforcementMode: ModeStrict, QuotaLimit: 50, QuotaWindowSeconds: 60, PolicyVersion: 2, Enabled: true,
	}

	// Install & freeze two loans in the same shard so borrowedTombstones reaches hard cap=2.
	for i := 1; i <= 2; i++ {
		l := BorrowedLoan{
			LoanID: fmt.Sprintf("tomb-fill-%d", i), BorrowerNodeID: "gw-2", BorrowerEpoch: 1,
			LenderNodeID: "gw-1", SourceLeaseID: "lease-1", PolicyVersion: 2,
			WindowStart: wStart, WindowEnd: wEnd, ExpiresAt: wStart.Add(20 * time.Second), GrantedAmount: 1,
		}
		if res := eng.ApplyBorrowedLoan(key, cfg, l); !res.Applied {
			t.Fatalf("fill loan %d failed: %+v", i, res)
		}
	}
	clk.Advance(20 * time.Second) // t = wStart + 25s (> loan ExpiresAt=20s, < wEnd=60s)
	eng.FreezeExpiredLoans(key)

	sh := eng.shardFor(key)
	sh.mu.Lock()
	if got := len(sh.borrowedTombstones); got != 2 {
		sh.mu.Unlock()
		t.Fatalf("expected 2 tombstones held at cap, got %d", got)
	}
	sh.mu.Unlock()

	// Expired, stale policy, window mismatch, and new valid loans MUST fail without overflowing cap=2!
	cases := []struct {
		name string
		cfg  RateConfig
		loan BorrowedLoan
	}{
		{
			name: "expired-at-full-tombstone-cap",
			cfg:  cfg,
			loan: BorrowedLoan{
				LoanID: "expired-over-cap", BorrowerNodeID: "gw-2", BorrowerEpoch: 1,
				LenderNodeID: "gw-1", SourceLeaseID: "lease-1", PolicyVersion: 2,
				WindowStart: wStart, WindowEnd: wEnd, ExpiresAt: clk.Now().Add(-time.Second), GrantedAmount: 2,
			},
		},
		{
			name: "stale-policy-at-full-tombstone-cap",
			cfg:  cfg,
			loan: BorrowedLoan{
				LoanID: "stale-over-cap", BorrowerNodeID: "gw-2", BorrowerEpoch: 1,
				LenderNodeID: "gw-1", SourceLeaseID: "lease-1", PolicyVersion: 1,
				WindowStart: wStart, WindowEnd: wEnd, ExpiresAt: wStart.Add(45 * time.Second), GrantedAmount: 2,
			},
		},
		{
			name: "fresh-valid-at-full-tombstone-cap",
			cfg:  cfg,
			loan: BorrowedLoan{
				LoanID: "fresh-over-cap", BorrowerNodeID: "gw-2", BorrowerEpoch: 1,
				LenderNodeID: "gw-1", SourceLeaseID: "lease-1", PolicyVersion: 2,
				WindowStart: wStart, WindowEnd: wEnd, ExpiresAt: wStart.Add(45 * time.Second), GrantedAmount: 2,
			},
		},
	}
	for _, tc := range cases {
		res := eng.ApplyBorrowedLoan(key, tc.cfg, tc.loan)
		if res.Applied || res.TerminalRecorded || res.Reason != "TOMBSTONE_CAPACITY_EXCEEDED" {
			t.Fatalf("%s: expected TOMBSTONE_CAPACITY_EXCEEDED with TerminalRecorded=false, got %+v", tc.name, res)
		}
		sh.mu.Lock()
		if len(sh.borrowedTombstones) > 2 {
			sh.mu.Unlock()
			t.Fatalf("%s: shard tombstone map exceeded cap 2: %d", tc.name, len(sh.borrowedTombstones))
		}
		sh.mu.Unlock()
	}

	// Advancing to wEnd + 1m (still inside 2m skew/replay grace) MUST NOT evict tombstones!
	clk.SetNow(wEnd.Add(time.Minute))
	sh.mu.Lock()
	pruneBorrowedTombstonesLocked(sh, clk.Now())
	if len(sh.borrowedTombstones) != 2 {
		sh.mu.Unlock()
		t.Fatalf("tombstones were evicted prematurely inside replay grace window, len=%d", len(sh.borrowedTombstones))
	}
	sh.mu.Unlock()

	// Past wEnd + 2m + 1s, old tombstones prune cleanly so next window grants succeed.
	w2Start := wEnd.Add(3 * time.Minute)
	w2End := w2Start.Add(time.Minute)
	clk.SetNow(w2Start)
	resNext := eng.ApplyBorrowedLoan(key, cfg, BorrowedLoan{
		LoanID: "next-window-loan", BorrowerNodeID: "gw-2", BorrowerEpoch: 1,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-2", PolicyVersion: 2,
		WindowStart: w2Start, WindowEnd: w2End, ExpiresAt: w2Start.Add(20 * time.Second), GrantedAmount: 2,
	})
	if !resNext.Applied {
		t.Fatalf("expected loan in fresh window after grace expiry to succeed, got %+v", resNext)
	}
}

func TestShardCapacityExceededBehaviorWithAndWithoutTombstoneRoom(t *testing.T) {
	wStart := time.Date(2026, 12, 6, 1, 0, 0, 0, time.UTC)
	wEnd := wStart.Add(time.Minute)
	clk := NewFakeClock(wStart.Add(5 * time.Second))
	eng := NewEngine(
		WithClock(clk),
		WithNodeIdentity("gw-2", 1),
		WithMaxBucketsPerShard(1),
		WithMaxRetiredPerShard(1),
	)
	cfg := RateConfig{
		RequestsPerSecond: 1000, BurstCapacity: 100, RequestCost: 1,
		EnforcementMode: ModeStrict, QuotaLimit: 50, QuotaWindowSeconds: 60, PolicyVersion: 1, Enabled: true,
	}

	k1 := BucketKey{TenantID: "t-sc-1", PolicyID: "p-sc", RouteID: "r-sc"}
	sh := eng.shardFor(k1)
	var k2 BucketKey
	for i := 0; i < 5000; i++ {
		cand := BucketKey{TenantID: fmt.Sprintf("t-sc-col-%d", i), PolicyID: "p-sc", RouteID: "r-sc"}
		if eng.shardFor(cand) == sh {
			k2 = cand
			break
		}
	}
	if k2.TenantID == "" {
		t.Fatal("failed to find colliding key on shard")
	}

	// Fill shard bucket capacity=1 with active k1 lease (expires at wStart+40s).
	eng.UpsertLease(k1, cfg, LeaseState{
		LeaseID: "lease-sc-active", PolicyID: "p-sc", PolicyVersion: 1, FencingToken: 1,
		WindowStart: wStart, WindowEnd: wEnd, ExpiresAt: wStart.Add(40 * time.Second),
		Allocated: 5, EnforcementMode: ModeStrict,
	})

	// 1. Colliding loan k2 rejected by SHARD_CAPACITY_EXCEEDED while tombstone capacity (1) is still available
	//    -> establishes authoritative terminal tombstone (TerminalRecorded=true).
	k2Loan := BorrowedLoan{
		LoanID: "loan-k2-cap", BorrowerNodeID: "gw-2", BorrowerEpoch: 1,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-src-1", PolicyVersion: 1,
		WindowStart: wStart, WindowEnd: wEnd, ExpiresAt: wStart.Add(45 * time.Second), GrantedAmount: 3,
	}
	res1 := eng.ApplyBorrowedLoan(k2, cfg, k2Loan)
	if res1.Applied || res1.Reason != "SHARD_CAPACITY_EXCEEDED" || !res1.TerminalRecorded {
		t.Fatalf("expected SHARD_CAPACITY_EXCEEDED with TerminalRecorded=true, got %+v", res1)
	}

	// 2. While tombstone slot (cap=1) is now occupied, another colliding k2 loan CANNOT record a tombstone
	//    -> returns TerminalRecorded=false so caller MUST withhold any refund.
	res2 := eng.ApplyBorrowedLoan(k2, cfg, BorrowedLoan{
		LoanID: "loan-k2-over", BorrowerNodeID: "gw-2", BorrowerEpoch: 1,
		LenderNodeID: "gw-1", SourceLeaseID: "lease-src-1", PolicyVersion: 1,
		WindowStart: wStart, WindowEnd: wEnd, ExpiresAt: wStart.Add(45 * time.Second), GrantedAmount: 3,
	})
	if res2.Applied || res2.TerminalRecorded || res2.Reason != "TOMBSTONE_CAPACITY_EXCEEDED" {
		t.Fatalf("expected TOMBSTONE_CAPACITY_EXCEEDED with TerminalRecorded=false when tombstone full, got %+v", res2)
	}

	// 3. Even if shard bucket capacity frees up within the same window (e.g., k1 closed/evicted),
	//    replaying loan-k2-cap MUST STILL be rejected as TERMINAL by its authoritative tombstone!
	sh.mu.Lock()
	delete(sh.entries, k1)
	sh.mu.Unlock()

	replay := eng.ApplyBorrowedLoan(k2, cfg, k2Loan)
	if replay.Applied || replay.Status != ApplyLoanStatusTerminal {
		t.Fatalf("replaying previously rejected k2 grant after bucket space reopened must be TERMINAL, got %+v", replay)
	}
}

func (c *FakeClock) SetNow(t time.Time) {
	c.mu.Lock()
	c.now = t.UTC()
	c.mu.Unlock()
}
