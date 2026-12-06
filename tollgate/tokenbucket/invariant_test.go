package tokenbucket

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRandomizedMultiGoroutineStateMachineInvariants(t *testing.T) {
	const totalBudget int64 = 150
	for seed := int64(1); seed <= 5; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			fc := NewFakeClock(time.Date(2026, 12, 5, 14, 0, 0, 0, time.UTC))
			eng := NewEngine(WithClock(fc))
			key := BucketKey{TenantID: "t-inv", PolicyID: "p-inv", RouteID: "r-inv"}

			// Simulated finite Arbiter budget tracker ensuring issued leases never exceed totalBudget.
			var arbiterMu sync.Mutex
			issuedRegular := int64(90)
			issuedStandby := int64(30) // regular + standby <= 120 < totalBudget=150
			fencing := int64(1)
			policyVer := int64(1)
			winStart := fc.Now()
			winEnd := winStart.Add(time.Minute)

			cfg := RateConfig{
				RequestsPerSecond:  100000,
				BurstCapacity:      1000,
				RequestCost:        1,
				EnforcementMode:    ModeBounded20,
				QuotaLimit:         totalBudget,
				QuotaWindowSeconds: 60,
				PolicyVersion:      1,
				Enabled:            true,
			}
			eng.UpsertLease(key, cfg, LeaseState{
				LeaseID:          "lease-init",
				PolicyID:         "p-inv",
				PolicyVersion:    1,
				FencingToken:     1,
				WindowStart:      winStart,
				WindowEnd:        winEnd,
				ExpiresAt:        winEnd,
				Allocated:        issuedRegular,
				StandbyAllocated: issuedStandby,
				EnforcementMode:  ModeBounded20,
			})

			type loanRec struct {
				id  string
				amt int64
			}

			var (
				totalLocalAllowed atomic.Int64
				muLoans           sync.Mutex
				activeLoans       []loanRec
				returnedSet       = make(map[string]int64)
				wg                sync.WaitGroup
			)

			// Run 6 concurrent workers exercising Allow, UpsertLease, ReserveForLoan, AckLentLoan,
			// ReconcileReturnedLoan (with duplicates), ExpireUncertainLentLoans, and policy version upgrade.
			for w := 0; w < 6; w++ {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					rng := rand.New(rand.NewSource(seed*100 + int64(workerID)))
					for step := 0; step < 120; step++ {
						op := rng.Intn(100)
						switch {
						case op < 55:
							cost := int64(rng.Intn(3) + 1)
							arbiterMu.Lock()
							localCfg := cfg
							arbiterMu.Unlock()
							if d := eng.Allow(key, localCfg, cost); d.Allowed {
								totalLocalAllowed.Add(cost)
							}
						case op < 68:
							// Renew / Upsert lease within finite remaining budget
							arbiterMu.Lock()
							rem := totalBudget - (issuedRegular + issuedStandby)
							add := int64(rng.Intn(5) + 1)
							if add > rem {
								add = rem
							}
							if add > 0 {
								issuedRegular += add
								fencing++
								eng.UpsertLease(key, cfg, LeaseState{
									LeaseID:          "lease-init",
									PolicyID:         "p-inv",
									PolicyVersion:    policyVer,
									FencingToken:     fencing,
									WindowStart:      winStart,
									WindowEnd:        winEnd,
									ExpiresAt:        winEnd,
									Allocated:        issuedRegular,
									StandbyAllocated: issuedStandby,
									EnforcementMode:  cfg.EnforcementMode,
								})
							}
							// Inject stale/lower-fencing UpsertLease (must be safely ignored without restoring consumed)
							eng.UpsertLease(key, RateConfig{
								RequestsPerSecond: 100000, BurstCapacity: 1000, RequestCost: 1,
								EnforcementMode: ModeStrict, QuotaLimit: 9999, QuotaWindowSeconds: 60,
								PolicyVersion: 0, Enabled: true,
							}, LeaseState{
								LeaseID: "lease-stale-old", PolicyID: "p-inv", PolicyVersion: 1, FencingToken: 0,
								WindowStart: winStart, WindowEnd: winEnd, ExpiresAt: winEnd, Allocated: 500,
							})
							arbiterMu.Unlock()
						case op < 78:
							loanID := fmt.Sprintf("loan-%d-%d-%d", seed, workerID, step)
							amt := int64(rng.Intn(4) + 1)
							exp := fc.Now().Add(200 * time.Millisecond)
							arbiterMu.Lock()
							ver := policyVer
							arbiterMu.Unlock()
							if _, lent, ok := eng.ReserveForLoan(key, loanID, fmt.Sprintf("peer-%d", workerID), winStart, ver, amt, exp); ok {
								_ = eng.AckLentLoan(key, loanID)
								muLoans.Lock()
								activeLoans = append(activeLoans, loanRec{id: lent.LoanID, amt: lent.Amount})
								muLoans.Unlock()
								// Verify duplicate ReserveForLoan with identical loanID is idempotent and does not double-debit.
								_, dupLent, dupOK := eng.ReserveForLoan(key, loanID, fmt.Sprintf("peer-%d", workerID), winStart, ver, amt, exp)
								if !dupOK || dupLent.Amount != lent.Amount {
									t.Errorf("ReserveForLoan idempotency mismatch for %s", loanID)
								}
							}
						case op < 88:
							muLoans.Lock()
							var picked loanRec
							if len(activeLoans) > 0 {
								idx := rng.Intn(len(activeLoans))
								picked = activeLoans[idx]
							}
							muLoans.Unlock()
							if picked.id != "" {
								consumed := int64(rng.Intn(int(picked.amt) + 1))
								unused := picked.amt - consumed
								rec1, dup1, cred1, _, _ := eng.ReconcileReturnedLoan(key, picked.id, "lease-init", consumed, unused)
								rec2, dup2, cred2, _, _ := eng.ReconcileReturnedLoan(key, picked.id, "lease-init", consumed, unused)
								if rec1 && !dup1 {
									muLoans.Lock()
									if prev, seen := returnedSet[picked.id]; seen && prev != cred1 {
										t.Errorf("inconsistent credit-back for %s: prev=%d now=%d", picked.id, prev, cred1)
									}
									returnedSet[picked.id] = cred1
									muLoans.Unlock()
									if !rec2 || !dup2 || cred2 != cred1 {
										t.Errorf("duplicate return %s expected reconciled=true duplicate=true cred=%d, got rec=%v dup=%v cred=%d",
											picked.id, cred1, rec2, dup2, cred2)
									}
								}
							}
						case op < 94:
							fc.Advance(25 * time.Millisecond)
							eng.ExpireUncertainLentLoans(50 * time.Millisecond)
						default:
							eng.SetArbiterDegraded(rng.Intn(2) == 0)
							arbiterMu.Lock()
							if step > 80 && policyVer == 1 {
								policyVer = 2
								cfg.PolicyVersion = 2
								cfg.EnforcementMode = ModeStrict
								eng.ApplyPolicy(key, cfg)
							}
							arbiterMu.Unlock()
						}
					}
				}(w)
			}
			wg.Wait()

			snap, ok := eng.GetLeaseSnapshot(key)
			if !ok {
				t.Fatalf("lease snapshot disappeared unexpectedly")
			}
			// Invariant 1: Consumed and StandbyConsumed stay non-negative and within allocated caps
			if snap.Consumed < 0 || snap.Consumed > snap.Allocated {
				t.Fatalf("regular consumed out of bounds: consumed=%d allocated=%d", snap.Consumed, snap.Allocated)
			}
			if snap.StandbyConsumed < 0 || snap.StandbyConsumed > snap.StandbyAllocated {
				t.Fatalf("standby consumed out of bounds: standbyConsumed=%d standbyAllocated=%d", snap.StandbyConsumed, snap.StandbyAllocated)
			}
			// Invariant 2: CloseLeaseForRelease accounts for all reserved/lent/uncertain capacity without exceeding Allocated
			rel, ok := eng.CloseLeaseForRelease(key, "lease-init")
			if !ok {
				t.Fatalf("expected CloseLeaseForRelease to succeed")
			}
			accountedRegular := rel.RegularConsumed + rel.LoanedConsumed + rel.UncertainLoaned
			if accountedRegular > rel.Allocated {
				t.Fatalf("regular accounting exceeded allocated: consumed=%d loaned=%d uncertain=%d > allocated=%d",
					rel.RegularConsumed, rel.LoanedConsumed, rel.UncertainLoaned, rel.Allocated)
			}
			if totalLocalAllowed.Load() > totalBudget {
				t.Fatalf("conservation violated: totalLocalAllowed=%d > totalBudget=%d", totalLocalAllowed.Load(), totalBudget)
			}
		})
	}
}

func BenchmarkEngineAllowStrictHit(b *testing.B) {
	eng := NewEngine()
	now := time.Now().UTC()
	key := BucketKey{TenantID: "bench-t", PolicyID: "bench-p", RouteID: "bench-r"}
	cfg := RateConfig{
		RequestsPerSecond:  10_000_000,
		BurstCapacity:      10_000_000,
		RequestCost:        1,
		EnforcementMode:    ModeStrict,
		QuotaLimit:         100_000_000,
		QuotaWindowSeconds: 60,
		PolicyVersion:      1,
		Enabled:            true,
	}
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID: "bench-lease", PolicyID: "bench-p", PolicyVersion: 1, FencingToken: 1,
		WindowStart: now, WindowEnd: now.Add(time.Minute), ExpiresAt: now.Add(time.Minute),
		Allocated: 100_000_000, EnforcementMode: ModeStrict,
	})

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if d := eng.Allow(key, cfg, 1); !d.Allowed {
			b.Fatalf("unexpected denial at iteration %d: %+v", i, d)
		}
	}
}

func BenchmarkEngineAllowParallelMultiTenant(b *testing.B) {
	eng := NewEngine()
	now := time.Now().UTC()
	const numTenants = 64
	keys := make([]BucketKey, numTenants)
	cfg := RateConfig{
		RequestsPerSecond:  10_000_000,
		BurstCapacity:      10_000_000,
		RequestCost:        1,
		EnforcementMode:    ModeStrict,
		QuotaLimit:         100_000_000,
		QuotaWindowSeconds: 60,
		PolicyVersion:      1,
		Enabled:            true,
	}
	for i := 0; i < numTenants; i++ {
		keys[i] = BucketKey{
			TenantID: fmt.Sprintf("bench-t-%d", i),
			PolicyID: "bench-p",
			RouteID:  "bench-r",
		}
		eng.UpsertLease(keys[i], cfg, LeaseState{
			LeaseID: fmt.Sprintf("bench-lease-%d", i), PolicyID: "bench-p", PolicyVersion: 1, FencingToken: 1,
			WindowStart: now, WindowEnd: now.Add(time.Minute), ExpiresAt: now.Add(time.Minute),
			Allocated: 100_000_000, EnforcementMode: ModeStrict,
		})
	}

	var idx atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := idx.Add(1)
			k := keys[n%numTenants]
			if d := eng.Allow(k, cfg, 1); !d.Allowed {
				b.Fatalf("unexpected denial: %+v", d)
			}
		}
	})
}

func BenchmarkEngineAllowDenied429(b *testing.B) {
	eng := NewEngine()
	now := time.Now().UTC()
	key := BucketKey{TenantID: "bench-exhausted", PolicyID: "bench-p", RouteID: "bench-r"}
	cfg := RateConfig{
		RequestsPerSecond:  10_000_000,
		BurstCapacity:      10_000_000,
		RequestCost:        1,
		EnforcementMode:    ModeStrict,
		QuotaLimit:         1,
		QuotaWindowSeconds: 60,
		PolicyVersion:      1,
		Enabled:            true,
	}
	eng.UpsertLease(key, cfg, LeaseState{
		LeaseID: "bench-exhausted", PolicyID: "bench-p", PolicyVersion: 1, FencingToken: 1,
		WindowStart: now, WindowEnd: now.Add(time.Minute), ExpiresAt: now.Add(time.Minute),
		Allocated: 1, Consumed: 1, EnforcementMode: ModeStrict,
	})

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if d := eng.Allow(key, cfg, 1); d.Allowed {
			b.Fatalf("expected denial on exhausted bucket")
		}
	}
}
