package admission_test

import (
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
)

const (
	luaMaxExactPowerOfTwo = int64(1) << 53
	fuzzFailureThreshold  = 2
	fuzzSuccessThreshold  = 1
	fuzzResetTimeout      = 10 * time.Millisecond
)

func FuzzMonotonicEpoch(f *testing.F) {
	if admission.MaxSafeLuaInt != luaMaxExactPowerOfTwo-1 {
		f.Fatalf("MaxSafeLuaInt = %d, want %d", admission.MaxSafeLuaInt, luaMaxExactPowerOfTwo-1)
	}

	f.Add(int64(1000), int64(0), int64(1), int64(100), false, uint8(0), "seed-normal")
	f.Add(int64(50), int64(-500), int64(2), int64(200), true, uint8(1), "seed-overage")
	f.Add(int64(100), int64(0), int64(1), int64(0), false, uint8(2), "seed-zero-delta")
	f.Add(int64(100), int64(0), int64(1), int64(-10), false, uint8(3), "seed-neg-delta")
	f.Add(admission.MaxSafeLuaInt, int64(0), int64(5), int64(1), false, uint8(4), "seed-max-lua")
	f.Add(int64(500), int64(0), admission.MaxSafeLuaInt, int64(10), false, uint8(5), "seed-max-epoch")
	f.Add(int64(500), int64(0), int64(-1), int64(10), false, uint8(6), "seed-neg-epoch")
	f.Add(int64(500), int64(-100), int64(3), int64(250), true, uint8(7), "seed-concurrent")

	f.Fuzz(func(t *testing.T, initialRemaining, overageLimit, epoch, delta int64, allowOverage bool, opMask uint8, idemSuffix string) {
		if overageLimit > 0 {
			overageLimit = -overageLimit
		}
		if overageLimit == -1<<63 {
			overageLimit = 0
		}

		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
			FailureThreshold: fuzzFailureThreshold,
			SuccessThreshold: fuzzSuccessThreshold,
			ResetTimeout:     fuzzResetTimeout,
			NowFunc:          func() time.Time { return now },
		})
		rdb := newMockRedisClient()
		repo := newMockStorageRepo()
		engine := admission.NewEngine(rdb, repo, cb, admission.EngineConfig{
			Timeout: admission.DefaultEngineTimeout,
			NowFunc: func() time.Time { return now },
		})

		tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9501")
		accountID := "acct-fuzz-01"
		meterID := "meter-fuzz-01"

		repo.setAccount(new(domain.Account{
			TenantID:       tenantID,
			AccountID:      accountID,
			Name:           testAccountNameSynth,
			Currency:       testCurrencySynth,
			Status:         domain.AccountStatusActive,
			AdmissionEpoch: epoch,
		}))
		repo.setMeter(tenantID, new(domain.Meter{
			TenantID:     tenantID,
			MeterID:      meterID,
			AllowOverage: allowOverage,
			OverageLimit: overageLimit,
		}))
		if opMask&0x01 == 0 {
			repo.setQuotaBalance(new(domain.QuotaBalance{
				TenantID:        tenantID,
				AccountID:       accountID,
				MeterID:         meterID,
				AllocatedAmount: max(int64(0), initialRemaining),
				RemainingAmount: initialRemaining,
			}))
		}

		if opMask&0x02 != 0 {
			rdb.setAvailable(false)
		}

		_ = engine.RehydrateQuota(t.Context(), tenantID, accountID, meterID)

		if opMask&0x04 != 0 && idemSuffix != "" {
			fp := admission.RequestFingerprint(accountID, meterID, delta)
			claim, claimErr := engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, "fuzz-"+idemSuffix, fp, time.Minute)
			if claimErr == nil && claim != nil && claim.Status == admission.IdempotencyClaimed && !claim.Degraded {
				if opMask&0x08 != 0 {
					_ = engine.ReleaseIdempotency(t.Context(), tenantID, "fuzz-"+idemSuffix, claim.Record.Nonce)
				} else {
					_ = engine.FinalizeIdempotency(t.Context(), tenantID, "fuzz-"+idemSuffix, claim.Record.Nonce, admission.IdempotencyRecord{
						Fingerprint:  fp,
						EventID:      "ev-fuzz",
						Remaining:    initialRemaining,
						Epoch:        epoch,
						WALPersisted: true,
					}, time.Hour)
				}
			}
		}

		res, err := engine.AdmitEvent(t.Context(), tenantID, accountID, meterID, delta)
		if err != nil {
			return
		}
		if res == nil {
			t.Fatal("AdmitEvent returned nil result with nil error")
		}
		if delta <= 0 {
			if res.Admitted || res.Reason != admission.ReasonInvalidRequestedAmount {
				t.Fatalf("non-positive delta=%d must be rejected with %s, got %+v", delta, admission.ReasonInvalidRequestedAmount, res)
			}
			return
		}
		if res.Admitted {
			if !allowOverage && initialRemaining >= 0 && res.Remaining < 0 {
				t.Fatalf("INV-02 violation: negative remaining=%d when allowOverage=false (init=%d, delta=%d)", res.Remaining, initialRemaining, delta)
			}
			if allowOverage && initialRemaining >= overageLimit && res.Remaining < overageLimit {
				t.Fatalf("overage floor violation: remaining=%d < overageLimit=%d", res.Remaining, overageLimit)
			}
			if epoch >= 0 && res.CurrentEpoch < epoch {
				t.Fatalf("epoch regressed: got %d < initial %d", res.CurrentEpoch, epoch)
			}
			_ = engine.RefundQuota(t.Context(), tenantID, accountID, meterID, delta, res.Degraded)
		}

		if opMask&0x10 != 0 {
			rdb.setAvailable(true)
			var wg sync.WaitGroup
			for i := range 2 {
				wg.Go(func() {
					_, _ = engine.AdmitEvent(t.Context(), tenantID, accountID, meterID, int64(i+1))
				})
			}
			wg.Wait()
		}

		if cb.PeekState() == admission.StateOpen {
			now = now.Add(fuzzResetTimeout)
			if got := cb.PeekState(); got != admission.StateOpen {
				t.Fatalf("PeekState mutated OPEN -> %s", got)
			}
		}
	})
}

func (m *mockStorageRepo) setMeter(tenantID uuid.UUID, meter *domain.Meter) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.meters[mockPairKey(tenantID, meter.MeterID)] = new(*meter)
}

func (m *mockStorageRepo) setQuotaBalance(bal *domain.QuotaBalance) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.balances[mockBalanceKey(bal.TenantID, bal.AccountID, bal.MeterID)] = new(*bal)
}
