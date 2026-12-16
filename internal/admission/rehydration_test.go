package admission_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
	"uuid"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	testTripsMetricName = "lateledger_redis_circuit_breaker_trips_total"
	testReasonLabelName = "reason"
)

func gatherCounterByReason(t *testing.T, reg *prometheus.Registry, metricName, reason string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("reg.Gather failed: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() != metricName {
			continue
		}
		for _, m := range fam.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == testReasonLabelName && lp.GetValue() == reason {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

func TestEngine_SplitBrainRecoveryAndMonotonicEpochFencing(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		injectFault                     func(t *testing.T, f *engineFixture, key string, s quotaSeed)
		name                            string
		delta, wantRemaining, wantEpoch int64
	}{
		{
			name: "evicted_redis_lazy_rehydration",
			injectFault: func(t *testing.T, f *engineFixture, _ string, s quotaSeed) {
				t.Helper()
				if _, err := f.repo.PessimisticAdmit(t.Context(), s.TenantID, s.AccountID, s.MeterID, 100); err != nil {
					t.Fatalf("pessimistic admit setup failed: %v", err)
				}
				f.rdb.clear()
			},
			delta:         200,
			wantRemaining: 700,
			wantEpoch:     2,
		},
		{
			name: "stale_redis_epoch_fencing",
			injectFault: func(t *testing.T, f *engineFixture, key string, s quotaSeed) {
				t.Helper()
				if _, err := f.repo.PessimisticAdmit(t.Context(), s.TenantID, s.AccountID, s.MeterID, 100); err != nil {
					t.Fatalf("pessimistic admit setup failed: %v", err)
				}
				mustRehydrateQuota(t, f.engine, s.TenantID, s.AccountID, s.MeterID)
				f.rdb.setEntry(key, mockRedisData{balance: 1000, epoch: 1})
			},
			delta:         100,
			wantRemaining: 800,
			wantEpoch:     2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			seed := quotaSeed{
				TenantID:  uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9004"),
				AccountID: "acct-synth-400",
				MeterID:   "meter-synth-04",
				Allocated: 1000,
				Remaining: 1000,
				Epoch:     1,
			}
			f := newTestEngine(t, admission.CircuitBreakerConfig{}, admission.EngineConfig{})
			key := seedAndRehydrate(t, f, seed)

			tc.injectFault(t, f, key, seed)

			res, err := f.engine.AdmitEvent(t.Context(), seed.TenantID, seed.AccountID, seed.MeterID, tc.delta)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !res.Admitted || res.Remaining != tc.wantRemaining || res.CurrentEpoch != tc.wantEpoch {
				t.Fatalf("got %+v, want admitted=true remaining=%d epoch=%d", res, tc.wantRemaining, tc.wantEpoch)
			}
		})
	}
}

func TestEngine_RehydrateQuota_BoundsAndEpoch(t *testing.T) {
	t.Parallel()

	evictTenant := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9011")

	cases := [...]struct {
		mutateAfterInitial            func(f *engineFixture, s quotaSeed)
		name                          string
		seed                          quotaSeed
		wantEvicted, wantRehydrateErr bool
	}{
		{
			name: "overage_limit_below_min_safe_lua_int_evicts_key",
			seed: quotaSeed{
				TenantID:     evictTenant,
				AccountID:    "acct-synth-rehydrate-overage",
				MeterID:      "meter-synth-01",
				Allocated:    5000,
				Remaining:    5000,
				AllowOverage: true,
				OverageLimit: -1000,
				Epoch:        1,
			},
			mutateAfterInitial: func(f *engineFixture, s quotaSeed) {
				f.repo.setMeterOverageLimit(s.TenantID, s.MeterID, -admission.MaxSafeLuaInt)
			},
			wantEvicted: true,
		},
		{
			name: "epoch_equals_max_safe_lua_int_evicts_key",
			seed: quotaSeed{
				TenantID:  evictTenant,
				AccountID: "acct-synth-rehydrate-maxepoch",
				MeterID:   "meter-synth-01",
				Allocated: 5000,
				Remaining: 5000,
				Epoch:     5,
			},
			mutateAfterInitial: func(f *engineFixture, s quotaSeed) {
				f.repo.setAccountEpoch(s.TenantID, s.AccountID, admission.MaxSafeLuaInt)
			},
			wantEvicted: true,
		},
		{
			name: "negative_epoch_evicts_key",
			seed: quotaSeed{
				TenantID:  evictTenant,
				AccountID: "acct-synth-rehydrate-negepoch",
				MeterID:   "meter-synth-01",
				Allocated: 5000,
				Remaining: 5000,
				Epoch:     5,
			},
			mutateAfterInitial: func(f *engineFixture, s quotaSeed) {
				f.repo.setAccountEpoch(s.TenantID, s.AccountID, -1)
			},
			wantEvicted: true,
		},
		{
			name: "stale_epoch_does_not_overwrite_cached_epoch",
			seed: quotaSeed{
				TenantID:  uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9020"),
				AccountID: "acct-synth-stale-cache",
				MeterID:   "meter-synth-01",
				Allocated: 1000,
				Remaining: 1000,
				Epoch:     5,
			},
			mutateAfterInitial: func(f *engineFixture, s quotaSeed) {
				f.rdb.setEntryEpoch(admission.QuotaKey(s.TenantID, s.AccountID, s.MeterID), 10)
			},
			wantRehydrateErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newDefaultTestEngine(t)
			key := seedAndRehydrate(t, f, tc.seed)
			if _, exists := f.rdb.getEntry(key); !exists {
				t.Fatal("expected Redis key to exist after initial rehydration")
			}

			tc.mutateAfterInitial(f, tc.seed)

			err := f.engine.RehydrateQuota(t.Context(), tc.seed.TenantID, tc.seed.AccountID, tc.seed.MeterID)
			if (err != nil) != tc.wantRehydrateErr {
				t.Fatalf("RehydrateQuota err = %v, wantErr = %v", err, tc.wantRehydrateErr)
			}

			if tc.wantEvicted {
				if _, exists := f.rdb.getEntry(key); exists {
					t.Fatal("expected Redis key to be evicted")
				}
				res, admitErr := f.engine.AdmitEvent(t.Context(), tc.seed.TenantID, tc.seed.AccountID, tc.seed.MeterID, 100)
				if admitErr != nil {
					t.Fatalf("AdmitEvent failed: %v", admitErr)
				}
				if gotCalls := f.repo.getAdmitCalls(); !res.Degraded || gotCalls != 1 {
					t.Fatalf("expected AdmitEvent to degrade to Postgres (admitCalls=1), got degraded=%v admitCalls=%d", res.Degraded, gotCalls)
				}
				return
			}

			f.rdb.setEntryEpoch(key, tc.seed.Epoch)

			res, admitErr := f.engine.AdmitEvent(t.Context(), tc.seed.TenantID, tc.seed.AccountID, tc.seed.MeterID, 100)
			if admitErr != nil {
				t.Fatalf("unexpected AdmitEvent error: %v", admitErr)
			}
			if !res.Admitted || res.CurrentEpoch != tc.seed.Epoch || res.Remaining != 900 {
				t.Fatalf("expected admission using preserved cached epoch %d, got %+v", tc.seed.Epoch, res)
			}
		})
	}
}

func TestEngine_RefundQuota(t *testing.T) {
	t.Parallel()

	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9001")
	accountID := "acct-synth-refund"
	meterID := "meter-synth-01"

	cases := [...]struct {
		run  func(t *testing.T, f *engineFixture)
		name string
	}{
		{
			name: "zero_or_negative_delta_noop",
			run: func(t *testing.T, f *engineFixture) {
				for _, delta := range [...]int64{0, -100} {
					if err := f.engine.RefundQuota(t.Context(), tenantID, accountID, meterID, delta, false); err != nil {
						t.Fatalf("expected nil error for delta=%d, got %v", delta, err)
					}
				}
			},
		},
		{
			name: "degraded_mode_refunds_directly_in_postgres",
			run: func(t *testing.T, f *engineFixture) {
				seedQuota(t, f.repo, quotaSeed{
					TenantID: tenantID, AccountID: accountID, MeterID: meterID,
					Allocated: 1000, Consumed: 500, Remaining: 500, Epoch: 1,
				})
				if err := f.engine.RefundQuota(t.Context(), tenantID, accountID, meterID, 200, true); err != nil {
					t.Fatalf("expected nil error, got %v", err)
				}
				bal, ok := f.repo.getBalance(tenantID, accountID, meterID)
				if !ok || bal.RemainingAmount != 700 || bal.ConsumedAmount != 300 {
					t.Fatalf("expected remaining=700 consumed=300, got exists=%v remaining=%d consumed=%d", ok, bal.RemainingAmount, bal.ConsumedAmount)
				}
			},
		},
		{
			name: "large_delta_refunds_in_postgres_when_degraded",
			run: func(t *testing.T, f *engineFixture) {
				seedQuota(t, f.repo, quotaSeed{
					TenantID: tenantID, AccountID: accountID, MeterID: meterID,
					Allocated: admission.MaxSafeLuaInt + 1010, Consumed: admission.MaxSafeLuaInt + 10, Remaining: 1000, Epoch: 1,
				})
				if err := f.engine.RefundQuota(t.Context(), tenantID, accountID, meterID, admission.MaxSafeLuaInt+5, true); err != nil {
					t.Fatalf("expected nil error, got %v", err)
				}
				bal, ok := f.repo.getBalance(tenantID, accountID, meterID)
				if !ok || bal.RemainingAmount != 1000+admission.MaxSafeLuaInt+5 {
					t.Fatalf("expected postgres refund when degraded=true, got exists=%v remaining=%d", ok, bal.RemainingAmount)
				}
			},
		},
		{
			name: "redis_hot_path_refund_increments_balance",
			run: func(t *testing.T, f *engineFixture) {
				key := admission.QuotaKey(tenantID, accountID, meterID)
				f.rdb.setEntry(key, mockRedisData{balance: 800, epoch: 1})
				seedAndRehydrate(t, f, quotaSeed{
					TenantID: tenantID, AccountID: accountID, MeterID: meterID,
					Allocated: 1000, Consumed: 200, Remaining: 800, Epoch: 1,
				})

				if err := f.engine.RefundQuota(t.Context(), tenantID, accountID, meterID, 200, false); err != nil {
					t.Fatalf("expected nil error, got %v", err)
				}
				entry, ok := f.rdb.getEntry(key)
				if !ok || entry.balance != 1000 {
					t.Fatalf("expected redis balance 1000, got exists=%v balance=%d", ok, entry.balance)
				}
			},
		},
		{
			name: "stale_epoch_in_redis_never_credits_postgres",
			run: func(t *testing.T, f *engineFixture) {
				s := quotaSeed{
					TenantID: tenantID, AccountID: "acct-synth-refund-stale", MeterID: meterID,
					Allocated: 1300, Consumed: 500, Remaining: 800, Epoch: 1,
				}
				key := admission.QuotaKey(s.TenantID, s.AccountID, s.MeterID)
				f.rdb.setEntry(key, mockRedisData{balance: s.Remaining, epoch: s.Epoch})
				seedAndRehydrate(t, f, s)
				f.rdb.setEntryEpoch(key, 2)

				if err := f.engine.RehydrateQuota(t.Context(), s.TenantID, s.AccountID, s.MeterID); err == nil {
					t.Fatal("expected RehydrateQuota to reject stale epoch")
				}
				if err := f.engine.RefundQuota(t.Context(), s.TenantID, s.AccountID, s.MeterID, 200, false); err == nil {
					t.Fatal("expected error on stale epoch refund, got nil")
				}

				entry, ok := f.rdb.getEntry(key)
				if !ok || entry.balance != s.Remaining {
					t.Fatalf("expected redis balance %d on stale epoch refund, got exists=%v bal=%d", s.Remaining, ok, entry.balance)
				}
				bal, ok := f.repo.getBalance(s.TenantID, s.AccountID, s.MeterID)
				if !ok || bal.RemainingAmount != s.Remaining || bal.ConsumedAmount != s.Consumed {
					t.Fatalf("CRITICAL INVARIANT VIOLATION: postgres balance mutated (exists=%v remaining=%d want %d, consumed=%d want %d)",
						ok, bal.RemainingAmount, s.Remaining, bal.ConsumedAmount, s.Consumed)
				}
			},
		},
		{
			name: "hot_path_boundary_max_safe_lua_int_never_credits_postgres",
			run: func(t *testing.T, f *engineFixture) {
				boundaryTenant := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9012")
				boundaryAcc := "acct-synth-refund-boundary"
				seedQuota(t, f.repo, quotaSeed{
					TenantID: boundaryTenant, AccountID: boundaryAcc, MeterID: meterID,
					Allocated: admission.MaxSafeLuaInt + 5000, Consumed: admission.MaxSafeLuaInt + 1000, Remaining: 4000, Epoch: 1,
				})
				for _, delta := range [...]int64{admission.MaxSafeLuaInt, admission.MaxSafeLuaInt + 100} {
					if err := f.engine.RefundQuota(t.Context(), boundaryTenant, boundaryAcc, meterID, delta, false); err != nil {
						t.Fatalf("unexpected error on hot-path RefundQuota(delta=%d): %v", delta, err)
					}
				}
				nilRdbEngine := admission.NewEngine(nil, f.repo, f.cb, admission.EngineConfig{Timeout: testDefaultEngineTimeout})
				if err := nilRdbEngine.RefundQuota(t.Context(), boundaryTenant, boundaryAcc, meterID, 500, false); err != nil {
					t.Fatalf("unexpected error on nil-rdb RefundQuota: %v", err)
				}
				if gotCalls := f.repo.getRefundCalls(); gotCalls != 0 {
					t.Fatalf("CRITICAL INVARIANT VIOLATION: repo.RefundQuota called %d times when degraded=false", gotCalls)
				}
				bal, ok := f.repo.getBalance(boundaryTenant, boundaryAcc, meterID)
				if !ok || bal.RemainingAmount != 4000 || bal.ConsumedAmount != admission.MaxSafeLuaInt+1000 {
					t.Fatalf("PostgreSQL balance mutated on hot-path refund: exists=%v remaining=%d consumed=%d", ok, bal.RemainingAmount, bal.ConsumedAmount)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t, newDefaultTestEngine(t))
		})
	}
}

func TestEngine_RefundQuota_LuaRejection(t *testing.T) {
	t.Parallel()

	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9031")
	accountID := "acct-synth-refund-reject"
	meterID := "meter-synth-01"

	cases := [...]struct {
		setup   func(t *testing.T, f *engineFixture, key string)
		name    string
		delta   int64
		wantErr bool
	}{
		{
			name: "lua_returns_1_succeeds",
			setup: func(t *testing.T, f *engineFixture, key string) {
				t.Helper()
				f.rdb.setEntry(key, mockRedisData{balance: 500, epoch: 1})
				mustRehydrateQuota(t, f.engine, tenantID, accountID, meterID)
			},
			delta: 100,
		},
		{
			name: "lua_returns_0_epoch_mismatch_errors",
			setup: func(t *testing.T, f *engineFixture, key string) {
				t.Helper()
				f.rdb.setEntry(key, mockRedisData{balance: 500, epoch: 1})
				mustRehydrateQuota(t, f.engine, tenantID, accountID, meterID)
				f.rdb.setEntryEpoch(key, 2)
			},
			delta:   100,
			wantErr: true,
		},
		{
			name: "lua_returns_0_max_safe_int_overflow_errors",
			setup: func(t *testing.T, f *engineFixture, key string) {
				t.Helper()
				f.rdb.setEntry(key, mockRedisData{balance: admission.MaxSafeLuaInt - 1, epoch: 1})
			},
			delta:   1,
			wantErr: true,
		},
		{
			name: "lua_returns_0_missing_hash_field_errors",
			setup: func(t *testing.T, f *engineFixture, _ string) {
				t.Helper()
				f.rdb.setEvalRefundFn(func(_ []string, _ ...any) (any, error) {
					return int64(0), nil
				})
			},
			delta:   50,
			wantErr: true,
		},
		{
			name: "lua_returns_non_int_errors",
			setup: func(t *testing.T, f *engineFixture, _ string) {
				t.Helper()
				f.rdb.setEvalRefundFn(func(_ []string, _ ...any) (any, error) {
					return "not-an-int", nil
				})
			},
			delta:   50,
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newDefaultTestEngine(t)
			seedQuota(t, f.repo, quotaSeed{
				TenantID: tenantID, AccountID: accountID, MeterID: meterID,
				Allocated: 1000, Remaining: 500, Epoch: 1,
			})

			key := admission.QuotaKey(tenantID, accountID, meterID)
			tc.setup(t, f, key)

			err := f.engine.RefundQuota(t.Context(), tenantID, accountID, meterID, tc.delta, false)
			if (err != nil) != tc.wantErr {
				t.Fatalf("RefundQuota() error = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}

func TestEngine_CircuitBreakerDoesNotTripOnClientNotFound(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name, accountID, meterID string
		attempts                 int
	}{
		{name: "missing_accounts", accountID: "acct-synth-missing", meterID: "meter-synth-01", attempts: 5},
		{name: "missing_meter", accountID: "acct-synth-exists", meterID: "meter-synth-missing", attempts: 5},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newDefaultTestEngine(t)
			tenantID := uuid.NewV7()
			if tc.name == "missing_meter" {
				f.repo.setAccount(new(domain.Account{
					TenantID:       tenantID,
					AccountID:      tc.accountID,
					AdmissionEpoch: 1,
				}))
			}

			for i := range tc.attempts {
				acc := fmt.Sprintf("%s-%d", tc.accountID, i)
				if tc.name == "missing_meter" {
					acc = tc.accountID
				}
				_, err := f.engine.AdmitEvent(t.Context(), tenantID, acc, tc.meterID, 100)
				if err == nil {
					t.Fatal("expected error for non-existent entity, got nil")
				}
				if !errors.Is(err, postgres.ErrNotFound) {
					t.Fatalf("expected ErrNotFound, got: %v", err)
				}
			}

			if !f.cb.Allow() {
				t.Fatal("circuit breaker was tripped by client not-found errors (THREAT-DOS-01 violation)")
			}
		})
	}
}

func TestEngine_CircuitBreaker_HealthyRedisNoFalseTrip(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		setup                      func(t *testing.T, f *engineFixture, key string, s quotaSeed)
		name                       string
		seed                       quotaSeed
		delta                      int64
		attempts                   int
		wantAdmitted, wantDegraded bool
	}{
		{
			name: "negative_balance_large_delta_denied_without_tripping_cb",
			seed: quotaSeed{
				TenantID: uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9032"), AccountID: "acct-synth-neg-large", MeterID: "meter-synth-01",
				Allocated: 100, Consumed: 105, Remaining: -5, Epoch: 1,
			},
			setup: func(t *testing.T, f *engineFixture, key string, s quotaSeed) {
				t.Helper()
				f.rdb.setEntry(key, mockRedisData{balance: s.Remaining, epoch: s.Epoch})
				mustRehydrateQuota(t, f.engine, s.TenantID, s.AccountID, s.MeterID)
			},
			delta:    admission.MaxSafeLuaInt - 1,
			attempts: 5,
		},
		{
			name: "consecutive_stale_epoch_rehydrate_rejections_leave_cb_closed",
			seed: quotaSeed{
				TenantID: uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9033"), AccountID: "acct-synth-stale-rehydrate", MeterID: "meter-synth-01",
				Allocated: 1000, Remaining: 1000, Epoch: 1,
			},
			setup: func(t *testing.T, f *engineFixture, key string, _ quotaSeed) {
				t.Helper()
				f.rdb.setEntry(key, mockRedisData{balance: 1000, epoch: 10})
			},
			delta:        10,
			attempts:     5,
			wantAdmitted: true,
			wantDegraded: true,
		},
		{
			name: "lua_status_minus_one_overflow_on_healthy_redis_leaves_cb_closed",
			seed: quotaSeed{
				TenantID: uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9034"), AccountID: "acct-synth-lua-minus-one", MeterID: "meter-synth-01",
				Allocated: 1000, Remaining: 1000, Epoch: 1,
			},
			setup: func(t *testing.T, f *engineFixture, key string, s quotaSeed) {
				t.Helper()
				f.rdb.setEntry(key, mockRedisData{balance: s.Remaining, epoch: s.Epoch})
				f.rdb.setEvalAdmitFn(func(_ []string, _ ...any) (any, error) {
					return []any{int64(-1), int64(0), s.Epoch}, nil
				})
				mustRehydrateQuota(t, f.engine, s.TenantID, s.AccountID, s.MeterID)
			},
			delta:        10,
			attempts:     5,
			wantAdmitted: true,
			wantDegraded: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newDefaultTestEngine(t)
			seedQuota(t, f.repo, tc.seed)
			key := admission.QuotaKey(tc.seed.TenantID, tc.seed.AccountID, tc.seed.MeterID)
			tc.setup(t, f, key, tc.seed)

			for i := range tc.attempts {
				res, err := f.engine.AdmitEvent(t.Context(), tc.seed.TenantID, tc.seed.AccountID, tc.seed.MeterID, tc.delta)
				if err != nil {
					t.Fatalf("attempt %d unexpected error: %v", i, err)
				}
				if res.Admitted != tc.wantAdmitted || res.Degraded != tc.wantDegraded {
					t.Fatalf("attempt %d got %+v, want admitted=%v degraded=%v", i, res, tc.wantAdmitted, tc.wantDegraded)
				}
			}

			if got := f.cb.State(); got != admission.StateClosed {
				t.Fatalf("expected CircuitBreaker StateClosed on healthy Redis, got %s", got)
			}
		})
	}
}

func TestEngine_CircuitBreakerTripsTotalMetric(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		injectErr        error
		name, wantReason string
	}{
		{
			name:       "redis_error_trips_with_failure_threshold_reason",
			injectErr:  errors.New("synth redis failure"),
			wantReason: telemetry.CircuitBreakerTripReasonThreshold,
		},
		{
			name:       "redis_timeout_trips_with_consecutive_timeouts_reason",
			injectErr:  context.DeadlineExceeded,
			wantReason: telemetry.CircuitBreakerTripReasonConsecutiveTimeouts,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			const (
				resetTimeout     = 100 * time.Millisecond
				failureThreshold = 2
			)
			f := newTestEngine(t, admission.CircuitBreakerConfig{
				FailureThreshold: failureThreshold,
				SuccessThreshold: failureThreshold,
				ResetTimeout:     resetTimeout,
				NowFunc:          func() time.Time { return now },
			}, admission.EngineConfig{Timeout: testDefaultEngineTimeout})

			reg := prometheus.NewRegistry()
			f.engine.SetMetrics(telemetry.NewMetrics(reg))

			tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9040")
			accountID := "acct-synth-trip-metric"
			meterID := "meter-synth-01"
			seedAndRehydrate(t, f, quotaSeed{
				TenantID: tenantID, AccountID: accountID, MeterID: meterID,
				Allocated: 1000, Remaining: 1000, Epoch: 1,
			})

			f.rdb.setEvalAdmitFn(func(_ []string, _ ...any) (any, error) {
				return nil, tc.injectErr
			})

			for range failureThreshold {
				if _, err := f.engine.AdmitEvent(t.Context(), tenantID, accountID, meterID, 10); err != nil {
					t.Fatalf("AdmitEvent unexpected error: %v", err)
				}
			}
			if got := f.cb.State(); got != admission.StateOpen {
				t.Fatalf("expected OPEN state after %d failures, got %s", failureThreshold, got)
			}
			if got := gatherCounterByReason(t, reg, testTripsMetricName, tc.wantReason); got != 1 {
				t.Fatalf("expected %s{reason=%q} == 1, got %v", testTripsMetricName, tc.wantReason, got)
			}

			if _, err := f.engine.AdmitEvent(t.Context(), tenantID, accountID, meterID, 10); err != nil {
				t.Fatalf("AdmitEvent while OPEN unexpected error: %v", err)
			}
			if got := gatherCounterByReason(t, reg, testTripsMetricName, tc.wantReason); got != 1 {
				t.Fatalf("expected no duplicate trip while already OPEN, got %v", got)
			}

			now = now.Add(resetTimeout)
			if _, err := f.engine.AdmitEvent(t.Context(), tenantID, accountID, meterID, 10); err != nil {
				t.Fatalf("AdmitEvent half-open probe unexpected error: %v", err)
			}
			if got := f.cb.State(); got != admission.StateOpen {
				t.Fatalf("expected OPEN state after failed half-open probe, got %s", got)
			}
			if got := gatherCounterByReason(t, reg, testTripsMetricName, tc.wantReason); got != 2 {
				t.Fatalf("expected %s{reason=%q} == 2 after half-open trip, got %v", testTripsMetricName, tc.wantReason, got)
			}
		})
	}
}
