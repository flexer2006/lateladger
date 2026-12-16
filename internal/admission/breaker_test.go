package admission_test

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/flexer2006/lateledger/internal/admission"
)

const (
	testFailureThreshold     = 3
	testSuccessThreshold     = 2
	testResetTimeout         = 100 * time.Millisecond
	testProbeResetTimeout    = 50 * time.Millisecond
	testProbeAdvance         = 60 * time.Millisecond
	testSynctestResetTimeout = 10 * time.Second
	testRaceFailureThreshold = 5
	testRaceSuccessThreshold = 3
	testRaceResetTimeout     = 10 * time.Millisecond
	testRaceFailureModulo    = 3
)

func TestCircuitBreaker_Transitions(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		check func(t *testing.T, cb *admission.CircuitBreaker, advance func(time.Duration))
		name  string
		cfg   admission.CircuitBreakerConfig
	}{
		{
			name: "initial_closed_state",
			cfg: admission.CircuitBreakerConfig{
				FailureThreshold: testFailureThreshold,
				SuccessThreshold: testSuccessThreshold,
				ResetTimeout:     testResetTimeout,
			},
			check: func(t *testing.T, cb *admission.CircuitBreaker, _ func(time.Duration)) {
				if cb.State() != admission.StateClosed {
					t.Fatalf("expected initial state CLOSED, got %s", cb.State())
				}
				if !cb.Allow() {
					t.Fatalf("expected Allow() to be true in CLOSED state")
				}
			},
		},
		{
			name: "trips_to_open_on_failures",
			cfg: admission.CircuitBreakerConfig{
				FailureThreshold: testFailureThreshold,
				SuccessThreshold: testSuccessThreshold,
				ResetTimeout:     testResetTimeout,
			},
			check: func(t *testing.T, cb *admission.CircuitBreaker, _ func(time.Duration)) {
				cb.RecordFailure()
				if cb.State() != admission.StateClosed {
					t.Fatalf("expected state CLOSED after 1 failure, got %s", cb.State())
				}

				cb.RecordFailure()
				if cb.State() != admission.StateClosed {
					t.Fatalf("expected state CLOSED after 2 failures, got %s", cb.State())
				}

				cb.RecordFailure()
				if cb.State() != admission.StateOpen {
					t.Fatalf("expected state OPEN after 3 failures, got %s", cb.State())
				}
				if cb.Allow() {
					t.Fatalf("expected Allow() to be false immediately after tripping to OPEN")
				}
			},
		},
		{
			name: "probes_and_recovers",
			cfg: admission.CircuitBreakerConfig{
				FailureThreshold: testFailureThreshold,
				SuccessThreshold: testSuccessThreshold,
				ResetTimeout:     testProbeResetTimeout,
			},
			check: func(t *testing.T, cb *admission.CircuitBreaker, advance func(time.Duration)) {
				for range testFailureThreshold {
					cb.RecordFailure()
				}
				if cb.State() != admission.StateOpen {
					t.Fatalf("expected OPEN, got %s", cb.State())
				}

				advance(testProbeAdvance)

				if !cb.Allow() {
					t.Fatalf("expected Allow() to be true after reset timeout elapsed")
				}
				if cb.State() != admission.StateHalfOpen {
					t.Fatalf("expected HALF_OPEN, got %s", cb.State())
				}

				cb.RecordSuccess()
				if cb.State() != admission.StateHalfOpen {
					t.Fatalf("expected still HALF_OPEN after 1 success, got %s", cb.State())
				}

				cb.RecordSuccess()
				if cb.State() != admission.StateClosed {
					t.Fatalf("expected CLOSED after 2 consecutive successes, got %s", cb.State())
				}
			},
		},
		{
			name: "half_open_probe_failure_trips_to_open",
			cfg: admission.CircuitBreakerConfig{
				FailureThreshold: testFailureThreshold,
				SuccessThreshold: testSuccessThreshold,
				ResetTimeout:     testProbeResetTimeout,
			},
			check: func(t *testing.T, cb *admission.CircuitBreaker, advance func(time.Duration)) {
				cb.Trip()
				if cb.State() != admission.StateOpen {
					t.Fatalf("expected OPEN, got %s", cb.State())
				}

				advance(testProbeAdvance)
				if !cb.Allow() {
					t.Fatalf("expected Allow() to be true in HALF_OPEN")
				}
				if cb.State() != admission.StateHalfOpen {
					t.Fatalf("expected HALF_OPEN, got %s", cb.State())
				}

				cb.RecordFailure()
				if cb.State() != admission.StateOpen {
					t.Fatalf("expected OPEN immediately after probe failure, got %s", cb.State())
				}
				if cb.Allow() {
					t.Fatalf("expected Allow() to be false immediately after tripping back to OPEN")
				}
			},
		},
		{
			name: "manual_trip_and_reset",
			cfg:  admission.CircuitBreakerConfig{},
			check: func(t *testing.T, cb *admission.CircuitBreaker, _ func(time.Duration)) {
				cb.Trip()
				if cb.State() != admission.StateOpen {
					t.Fatalf("expected OPEN after Trip(), got %s", cb.State())
				}

				cb.Reset()
				if cb.State() != admission.StateClosed {
					t.Fatalf("expected CLOSED after Reset(), got %s", cb.State())
				}
				if !cb.Allow() {
					t.Fatalf("expected Allow() to be true after Reset()")
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			cfg := tc.cfg
			cfg.NowFunc = func() time.Time { return now }
			cb := admission.NewCircuitBreaker(cfg)
			tc.check(t, cb, func(d time.Duration) {
				now = now.Add(d)
			})
		})
	}
}

func TestCircuitBreaker_Synctest_Transitions(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
			FailureThreshold: testFailureThreshold,
			SuccessThreshold: testSuccessThreshold,
			ResetTimeout:     testSynctestResetTimeout,
		})

		if cb.State() != admission.StateClosed {
			t.Fatalf("expected CLOSED, got %s", cb.State())
		}
		if !cb.Allow() {
			t.Fatalf("expected Allow() to be true in CLOSED")
		}

		for range testFailureThreshold {
			cb.RecordFailure()
		}
		if cb.State() != admission.StateOpen {
			t.Fatalf("expected OPEN after %d failures, got %s", testFailureThreshold, cb.State())
		}
		if cb.Allow() {
			t.Fatalf("expected Allow() to be false immediately after tripping to OPEN")
		}

		synctest.Sleep(testSynctestResetTimeout)

		if !cb.Allow() {
			t.Fatalf("expected Allow() to be true in HALF_OPEN probe")
		}
		if cb.State() != admission.StateHalfOpen {
			t.Fatalf("expected HALF_OPEN, got %s", cb.State())
		}

		cb.RecordSuccess()
		if cb.State() != admission.StateHalfOpen {
			t.Fatalf("expected still HALF_OPEN, got %s", cb.State())
		}

		cb.RecordSuccess()
		if cb.State() != admission.StateClosed {
			t.Fatalf("expected CLOSED after 2 successes, got %s", cb.State())
		}

		for range testFailureThreshold {
			cb.RecordFailure()
		}
		synctest.Sleep(testSynctestResetTimeout)
		_ = cb.Allow()
		if cb.State() != admission.StateHalfOpen {
			t.Fatalf("expected HALF_OPEN, got %s", cb.State())
		}
		cb.RecordFailure()
		if cb.State() != admission.StateOpen {
			t.Fatalf("expected immediate trip back to OPEN on probe failure, got %s", cb.State())
		}
	})
}

func TestCircuitBreaker_ConcurrentRaces(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name                                                       string
		goroutines, iterations, failureThreshold, successThreshold int
		resetTimeout                                               time.Duration
	}{
		{
			name:             "default_contention",
			goroutines:       20,
			iterations:       500,
			failureThreshold: testRaceFailureThreshold,
			successThreshold: testRaceSuccessThreshold,
			resetTimeout:     testRaceResetTimeout,
		},
		{
			name:             "tight_threshold_contention",
			goroutines:       16,
			iterations:       300,
			failureThreshold: 1,
			successThreshold: 1,
			resetTimeout:     time.Millisecond,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
				FailureThreshold: tc.failureThreshold,
				SuccessThreshold: tc.successThreshold,
				ResetTimeout:     tc.resetTimeout,
			})

			var wg sync.WaitGroup
			for g := range tc.goroutines {
				wg.Go(func() {
					for i := range tc.iterations {
						if cb.Allow() {
							if (g+i)%testRaceFailureModulo == 0 {
								cb.RecordFailure()
							} else {
								cb.RecordSuccess()
							}
						} else {
							cb.RecordFailure()
						}
						_ = cb.State()
						_ = cb.PeekState()
						_, _, _ = cb.Stats()
					}
				})
			}

			wg.Wait()
		})
	}
}

func TestCircuitBreaker_PeekState_DoesNotMutateOpenToHalfOpen(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		ResetTimeout:     testProbeResetTimeout,
		NowFunc:          func() time.Time { return now },
	})
	cb.Trip()
	if got := cb.PeekState(); got != admission.StateOpen {
		t.Fatalf("expected PeekState OPEN, got %s", got)
	}

	now = now.Add(testProbeAdvance)
	if got := cb.PeekState(); got != admission.StateOpen {
		t.Fatalf("expected PeekState to stay OPEN past resetTimeout without mutating, got %s", got)
	}
	if got := cb.State(); got != admission.StateHalfOpen {
		t.Fatalf("expected State() to transition OPEN -> HALF_OPEN, got %s", got)
	}
	if got := cb.PeekState(); got != admission.StateHalfOpen {
		t.Fatalf("expected PeekState HALF_OPEN after transition, got %s", got)
	}
}

func TestCircuitBreaker_HalfOpenSingleProbeGuard(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 2,
		ResetTimeout:     testProbeResetTimeout,
		NowFunc:          func() time.Time { return now },
	})
	cb.Trip()
	now = now.Add(testProbeAdvance)

	if !cb.Allow() {
		t.Fatal("expected first HALF_OPEN probe Allow() == true")
	}
	if cb.Allow() {
		t.Fatal("expected concurrent second HALF_OPEN probe Allow() == false while probe in flight")
	}

	cb.ReleaseHalfOpenProbe()
	if !cb.Allow() {
		t.Fatal("expected Allow() == true after ReleaseHalfOpenProbe()")
	}
	if cb.Allow() {
		t.Fatal("expected concurrent probe Allow() == false while second probe in flight")
	}

	cb.RecordSuccess()
	if !cb.Allow() {
		t.Fatal("expected Allow() == true after first probe RecordSuccess()")
	}
	cb.RecordSuccess()
	if got := cb.PeekState(); got != admission.StateClosed {
		t.Fatalf("expected CLOSED after 2 successes, got %s", got)
	}
	if !cb.Allow() {
		t.Fatal("expected Allow() == true in CLOSED state")
	}
}

func TestCircuitBreaker_OnStateChange_SerializedOrder(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		ResetTimeout:     testProbeResetTimeout,
		NowFunc:          func() time.Time { return now },
	})

	var mu sync.Mutex
	var states []admission.State
	cb.SetOnStateChange(func(s admission.State) {
		mu.Lock()
		states = append(states, s)
		mu.Unlock()
	})

	cb.Trip()
	now = now.Add(testProbeAdvance)
	if !cb.Allow() {
		t.Fatal("expected HALF_OPEN probe allowed")
	}
	cb.RecordSuccess()

	mu.Lock()
	defer mu.Unlock()
	want := []admission.State{admission.StateClosed, admission.StateOpen, admission.StateHalfOpen, admission.StateClosed}
	if len(states) != len(want) {
		t.Fatalf("got states %v, want %v", states, want)
	}
	for i := range want {
		if states[i] != want[i] {
			t.Fatalf("state[%d] = %v, want %v (full: %v)", i, states[i], want[i], states)
		}
	}
}
