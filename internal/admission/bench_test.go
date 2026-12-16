package admission_test

import (
	"testing"
	"time"
	"uuid"

	"github.com/flexer2006/lateledger/internal/admission"
)

const (
	benchInitialQuota     int64 = 1_000_000_000_000_000
	benchOverageLimit     int64 = -1_000_000_000_000
	benchInitialEpoch     int64 = 1
	benchEventDelta       int64 = 1
	benchFailureThreshold       = 1
	benchResetTimeout           = time.Hour
)

func BenchmarkQuotaKey_Formatting(b *testing.B) {
	tenantID := uuid.New()
	accountID := "acct-synth-bench-key"
	meterID := "meter-synth-01"

	b.ReportAllocs()
	for b.Loop() {
		key := admission.QuotaKey(tenantID, accountID, meterID)
		if len(key) == 0 {
			b.Fatal("empty key")
		}
	}
}

func BenchmarkAdmission_RedisHotPath_Unit(b *testing.B) {
	tenantID := uuid.New()
	accountID := "acct-synth-bench-01"
	meterID := "meter-synth-bench-01"

	f := newTestEngine(b, admission.CircuitBreakerConfig{}, admission.EngineConfig{})
	seedAndRehydrate(b, f, quotaSeed{
		TenantID:     tenantID,
		AccountID:    accountID,
		MeterID:      meterID,
		Allocated:    benchInitialQuota,
		Remaining:    benchInitialQuota,
		OverageLimit: benchOverageLimit,
		Epoch:        benchInitialEpoch,
		AllowOverage: true,
	})

	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		res, err := f.engine.AdmitEvent(ctx, tenantID, accountID, meterID, benchEventDelta)
		if err != nil || !res.Admitted {
			b.Fatalf("unexpected admission failure: res=%+v, err=%v", res, err)
		}
	}
}

func BenchmarkAdmission_PostgresFallback_Unit(b *testing.B) {
	tenantID := uuid.New()
	accountID := "acct-synth-bench-02"
	meterID := "meter-synth-bench-02"

	repo := newMockStorageRepo()
	seedQuota(b, repo, quotaSeed{
		TenantID:     tenantID,
		AccountID:    accountID,
		MeterID:      meterID,
		Allocated:    benchInitialQuota,
		Remaining:    benchInitialQuota,
		OverageLimit: benchOverageLimit,
		Epoch:        benchInitialEpoch,
		AllowOverage: true,
	})

	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: benchFailureThreshold,
		ResetTimeout:     benchResetTimeout,
	})
	cb.Trip()

	engine := admission.NewEngine(nil, repo, cb, admission.EngineConfig{})
	ctx := b.Context()

	b.ReportAllocs()
	for b.Loop() {
		res, err := engine.AdmitEvent(ctx, tenantID, accountID, meterID, benchEventDelta)
		if err != nil || !res.Admitted {
			b.Fatalf("unexpected fallback admission failure: res=%+v, err=%v", res, err)
		}
	}
}
