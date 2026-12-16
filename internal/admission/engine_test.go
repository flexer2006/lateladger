package admission_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/flexer2006/lateledger/internal/admission"
)

func TestEngine_HotPathAdmission(t *testing.T) {
	t.Parallel()

	type step struct {
		wantReason                      string
		delta, wantRemaining, wantEpoch int64
		wantAdmitted                    bool
	}

	cases := [...]struct {
		name  string
		steps []step
		seed  quotaSeed
	}{
		{
			name: "success_sequential_deductions",
			seed: quotaSeed{
				TenantID:  uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9001"),
				AccountID: "acct-synth-100",
				MeterID:   "meter-synth-01",
				Allocated: 1000,
				Remaining: 1000,
				Epoch:     1,
			},
			steps: []step{
				{delta: 200, wantAdmitted: true, wantRemaining: 800, wantEpoch: 1, wantReason: admission.ReasonAdmitted},
				{delta: 300, wantAdmitted: true, wantRemaining: 500, wantEpoch: 1, wantReason: admission.ReasonAdmitted},
			},
		},
		{
			name: "quota_exceeded_no_deduction",
			seed: quotaSeed{
				TenantID:  uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9002"),
				AccountID: "acct-synth-200",
				MeterID:   "meter-synth-02",
				Allocated: 100,
				Remaining: 100,
				Epoch:     1,
			},
			steps: []step{
				{delta: 150, wantAdmitted: false, wantRemaining: 100, wantEpoch: 1, wantReason: admission.ReasonQuotaExceeded},
			},
		},
		{
			name: "allow_overage_clamping",
			seed: quotaSeed{
				TenantID:     uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9005"),
				AccountID:    "acct-synth-500",
				MeterID:      "meter-synth-05",
				Allocated:    100,
				Remaining:    100,
				AllowOverage: true,
				OverageLimit: -500,
				Epoch:        1,
			},
			steps: []step{
				{delta: 300, wantAdmitted: true, wantRemaining: -200, wantEpoch: 1, wantReason: admission.ReasonAdmitted},
				{delta: 400, wantAdmitted: false, wantRemaining: -200, wantEpoch: 1, wantReason: admission.ReasonQuotaExceeded},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newTestEngine(t, admission.CircuitBreakerConfig{}, admission.EngineConfig{})
			seedQuota(t, f.repo, tc.seed)

			for i, st := range tc.steps {
				res, err := f.engine.AdmitEvent(t.Context(), tc.seed.TenantID, tc.seed.AccountID, tc.seed.MeterID, st.delta)
				if err != nil {
					t.Fatalf("step %d unexpected error: %v", i, err)
				}
				if res.Admitted != st.wantAdmitted || res.Remaining != st.wantRemaining || res.Degraded || res.CurrentEpoch != st.wantEpoch || res.Reason != st.wantReason {
					t.Fatalf("step %d got %+v, want admitted=%v remaining=%d degraded=false epoch=%d reason=%s",
						i, res, st.wantAdmitted, st.wantRemaining, st.wantEpoch, st.wantReason)
				}
			}
		})
	}
}

func TestEngine_RedisOutage_GracefulDegradationToPostgres(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name             string
		failureThreshold int
		wantStateAfter2  admission.State
	}{
		{
			name:             "trips_open_after_two_failures",
			failureThreshold: 2,
			wantStateAfter2:  admission.StateOpen,
		},
		{
			name:             "trips_open_immediately_on_first_failure",
			failureThreshold: 1,
			wantStateAfter2:  admission.StateOpen,
		},
	}

	steps := [...]struct {
		wantEpoch, wantRemaining int64
		checkBreaker             bool
	}{
		{wantEpoch: 2, wantRemaining: 400},
		{wantEpoch: 3, wantRemaining: 300, checkBreaker: true},
		{wantEpoch: 4, wantRemaining: 200},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9003")
			accountID := "acct-synth-300"
			meterID := "meter-synth-03"

			f := newTestEngine(t, admission.CircuitBreakerConfig{
				FailureThreshold: tc.failureThreshold,
				ResetTimeout:     100 * time.Millisecond,
			}, admission.EngineConfig{})
			seedQuota(t, f.repo, quotaSeed{
				TenantID:  tenantID,
				AccountID: accountID,
				MeterID:   meterID,
				Allocated: 500,
				Remaining: 500,
				Epoch:     1,
			})
			f.rdb.setAvailable(false)

			for i, st := range steps {
				res, err := f.engine.AdmitEvent(t.Context(), tenantID, accountID, meterID, 100)
				if err != nil {
					t.Fatalf("step %d expected zero 500 errors on Redis outage, got err: %v", i, err)
				}
				if !res.Admitted || !res.Degraded || res.CurrentEpoch != st.wantEpoch || res.Remaining != st.wantRemaining {
					t.Fatalf("step %d expected admitted=true degraded=true epoch=%d remaining=%d, got %+v",
						i, st.wantEpoch, st.wantRemaining, res)
				}
				if st.checkBreaker && f.cb.State() != tc.wantStateAfter2 {
					t.Fatalf("expected circuit breaker state %s, got %s", tc.wantStateAfter2, f.cb.State())
				}
			}
		})
	}
}

func TestEngine_ConcurrentAdmission(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name, accountID, meterID                                  string
		initialQuota, unitsPerRequest, wantAdmitted, wantRejected int64
		goroutines, requestsPerRoutine                            int
		tenantID                                                  uuid.UUID
		preseedCache, useBarrier, verifyPostExhaust               bool
	}{
		{
			name:               "seeded_cache_race_safety",
			tenantID:           uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9006"),
			accountID:          "acct-synth-600",
			meterID:            "meter-synth-06",
			initialQuota:       1000,
			unitsPerRequest:    2,
			goroutines:         20,
			requestsPerRoutine: 50,
			wantAdmitted:       500,
			wantRejected:       500,
			preseedCache:       true,
		},
		{
			name:               "unseeded_cache_no_clobber",
			tenantID:           uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9007"),
			accountID:          "acct-synth-700",
			meterID:            "meter-synth-07",
			initialQuota:       20000,
			unitsPerRequest:    100,
			goroutines:         200,
			requestsPerRoutine: 1,
			wantAdmitted:       200,
			wantRejected:       0,
			useBarrier:         true,
			verifyPostExhaust:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newTestEngine(t, admission.CircuitBreakerConfig{}, admission.EngineConfig{})
			seed := quotaSeed{
				TenantID:  tc.tenantID,
				AccountID: tc.accountID,
				MeterID:   tc.meterID,
				Allocated: tc.initialQuota,
				Remaining: tc.initialQuota,
				Epoch:     1,
			}
			if tc.preseedCache {
				seedAndRehydrate(t, f, seed)
			} else {
				seedQuota(t, f.repo, seed)
			}

			var wg sync.WaitGroup
			var admittedCount, rejectedCount atomic.Int64
			ctx := t.Context()

			startBarrier := make(chan struct{})
			if !tc.useBarrier {
				close(startBarrier)
			}

			for range tc.goroutines {
				wg.Go(func() {
					<-startBarrier
					for range tc.requestsPerRoutine {
						res, err := f.engine.AdmitEvent(ctx, tc.tenantID, tc.accountID, tc.meterID, tc.unitsPerRequest)
						if err != nil {
							t.Errorf("admit error: %v", err)
							return
						}
						if res.Admitted {
							admittedCount.Add(1)
						} else {
							rejectedCount.Add(1)
						}
					}
				})
			}

			if tc.useBarrier {
				close(startBarrier)
			}
			wg.Wait()

			gotAdmitted := admittedCount.Load()
			gotRejected := rejectedCount.Load()
			totalAdmittedUnits := gotAdmitted * tc.unitsPerRequest
			if totalAdmittedUnits > tc.initialQuota {
				t.Fatalf("CRITICAL ZERO-OVER-ADMISSION VIOLATION (INV-02): Admitted %d units, exceeding limit %d!", totalAdmittedUnits, tc.initialQuota)
			}
			if gotAdmitted != tc.wantAdmitted {
				t.Fatalf("expected %d admitted requests, got %d (units: %d)", tc.wantAdmitted, gotAdmitted, totalAdmittedUnits)
			}
			if gotRejected != tc.wantRejected {
				t.Fatalf("expected %d rejected requests, got %d", tc.wantRejected, gotRejected)
			}

			if !tc.verifyPostExhaust {
				return
			}

			key := admission.QuotaKey(tc.tenantID, tc.accountID, tc.meterID)
			entry, exists := f.rdb.getEntry(key)
			if !exists {
				t.Fatalf("expected quota key %s to exist in Redis after lazy rehydration", key)
			}
			if entry.epoch != 1 {
				t.Fatalf("expected final epoch to be 1, got %d", entry.epoch)
			}
			if entry.balance != 0 {
				t.Fatalf("CRITICAL F-INV02-OVER-ADMIT DEFECT: expected final Redis balance 0, got %d", entry.balance)
			}

			resPost, err := f.engine.AdmitEvent(t.Context(), tc.tenantID, tc.accountID, tc.meterID, tc.unitsPerRequest)
			if err != nil {
				t.Fatalf("unexpected error on subsequent admission: %v", err)
			}
			if resPost.Admitted || resPost.Reason != admission.ReasonQuotaExceeded || resPost.Remaining != 0 {
				t.Fatalf("expected quota exceeded rejection with remaining=0, got %+v", resPost)
			}
		})
	}
}

func TestEngine_LuaSafeFloatGuard(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name             string
		remaining, delta int64
	}{
		{
			name:      "delta_equals_max_safe_lua_int",
			remaining: admission.MaxSafeLuaInt + 1000,
			delta:     admission.MaxSafeLuaInt,
		},
		{
			name:      "delta_exceeds_max_safe_lua_int",
			remaining: admission.MaxSafeLuaInt + 1100,
			delta:     admission.MaxSafeLuaInt + 100,
		},
		{
			name:      "large_balance_routes_to_postgres",
			remaining: admission.MaxSafeLuaInt + 5000,
			delta:     100,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tenantID := uuid.NewV7()
			accountID := "acct-synth-float"
			meterID := "meter-synth-01"

			f := newDefaultTestEngine(t)
			seedQuota(t, f.repo, quotaSeed{
				TenantID:  tenantID,
				AccountID: accountID,
				MeterID:   meterID,
				Allocated: tc.remaining,
				Remaining: tc.remaining,
				Epoch:     1,
			})

			res, err := f.engine.AdmitEvent(t.Context(), tenantID, accountID, meterID, tc.delta)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !res.Degraded {
				t.Fatalf("expected admission to degrade to postgres, got Degraded=false")
			}
			if !res.Admitted {
				t.Fatalf("expected admission to succeed via postgres fallback, got: %+v", res)
			}
		})
	}
}

func TestEngine_MalformedLuaTuple_DegradesToPostgres(t *testing.T) {
	t.Parallel()

	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9021")
	accountID := "acct-synth-malformed"
	meterID := "meter-synth-01"

	cases := [...]struct {
		val  any
		name string
	}{
		{name: "short_tuple", val: []any{int64(1), int64(100)}},
		{name: "non_int_status", val: []any{"bad", int64(100), int64(1)}},
		{name: "non_int_balance", val: []any{int64(1), "bad", int64(1)}},
		{name: "non_int_epoch", val: []any{int64(1), int64(100), "bad"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newTestEngine(t, admission.CircuitBreakerConfig{}, admission.EngineConfig{})
			seedAndRehydrate(t, f, quotaSeed{
				TenantID:  tenantID,
				AccountID: accountID,
				MeterID:   meterID,
				Allocated: 500,
				Remaining: 500,
				Epoch:     1,
			})

			f.rdb.setEvalAdmitFn(func(_ []string, _ ...any) (any, error) {
				return tc.val, nil
			})

			res, err := f.engine.AdmitEvent(t.Context(), tenantID, accountID, meterID, 50)
			if err != nil {
				t.Fatalf("expected fallback to postgres, got error: %v", err)
			}
			if !res.Degraded || !res.Admitted {
				t.Fatalf("expected degraded postgres admission, got %+v", res)
			}
		})
	}
}
