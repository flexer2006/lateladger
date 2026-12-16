package admission

import (
	"sync"
	"time"
)

type State int

const (
	StateClosed State = iota
	StateHalfOpen
	StateOpen
)

const (
	DefaultFailureThreshold = 3
	DefaultSuccessThreshold = 5
	DefaultResetTimeout     = 30 * time.Second

	maxHalfOpenProbes = 1

	stateNameClosed   = "CLOSED"
	stateNameHalfOpen = "HALF_OPEN"
	stateNameOpen     = "OPEN"
	stateNameUnknown  = "UNKNOWN"
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return stateNameClosed
	case StateHalfOpen:
		return stateNameHalfOpen
	case StateOpen:
		return stateNameOpen
	default:
		return stateNameUnknown
	}
}

type CircuitBreakerConfig struct {
	NowFunc                            func() time.Time
	FailureThreshold, SuccessThreshold int
	ResetTimeout                       time.Duration
}

type CircuitBreaker struct {
	lastStateChange                                                                          time.Time
	nowFunc                                                                                  func() time.Time
	onStateChange                                                                            func(State)
	notifySeq, lastNotifiedSeq                                                               uint64
	resetTimeout                                                                             time.Duration
	state                                                                                    State
	failureCount, consecutiveSuccesses, failureThreshold, successThreshold, halfOpenInFlight int
	mu, notifyMu                                                                             sync.Mutex
}

func (cb *CircuitBreaker) dispatchStateChange(fn func(State), st State, seq uint64) {
	if fn == nil {
		return
	}
	cb.notifyMu.Lock()
	defer cb.notifyMu.Unlock()
	if seq <= cb.lastNotifiedSeq {
		return
	}
	cb.lastNotifiedSeq = seq
	fn(st)
}

func (cb *CircuitBreaker) SetOnStateChange(fn func(State)) {
	cb.mu.Lock()
	cb.onStateChange = fn
	st := cb.state
	cb.notifySeq++
	seq := cb.notifySeq
	cb.mu.Unlock()

	cb.dispatchStateChange(fn, st, seq)
}

func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	for _, d := range [...]struct {
		dst      *int
		fallback int
	}{
		{&cfg.FailureThreshold, DefaultFailureThreshold},
		{&cfg.SuccessThreshold, DefaultSuccessThreshold},
	} {
		if *d.dst <= 0 {
			*d.dst = d.fallback
		}
	}
	if cfg.ResetTimeout <= 0 {
		cfg.ResetTimeout = DefaultResetTimeout
	}
	nowFn := cfg.NowFunc
	if nowFn == nil {
		nowFn = time.Now
	}

	return new(CircuitBreaker{
		state:            StateClosed,
		failureThreshold: cfg.FailureThreshold,
		successThreshold: cfg.SuccessThreshold,
		resetTimeout:     cfg.ResetTimeout,
		lastStateChange:  nowFn(),
		nowFunc:          nowFn,
	})
}

func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	oldState := cb.state
	now := cb.nowFunc()
	var notify func(State)
	var notifyState State
	var seq uint64
	allowed := true

	switch cb.state {
	case StateOpen:
		if now.Sub(cb.lastStateChange) >= cb.resetTimeout {
			cb.state = StateHalfOpen
			cb.consecutiveSuccesses = 0
			cb.halfOpenInFlight = 1
			cb.lastStateChange = now
			if cb.onStateChange != nil && cb.state != oldState {
				cb.notifySeq++
				seq = cb.notifySeq
				notify = cb.onStateChange
				notifyState = cb.state
			}
		} else {
			allowed = false
		}
	case StateHalfOpen:
		if cb.halfOpenInFlight >= maxHalfOpenProbes {
			allowed = false
		} else {
			cb.halfOpenInFlight++
		}
	case StateClosed:
	}
	cb.mu.Unlock()

	cb.dispatchStateChange(notify, notifyState, seq)
	return allowed
}

func (cb *CircuitBreaker) ReleaseHalfOpenProbe() {
	cb.mu.Lock()
	if cb.state == StateHalfOpen && cb.halfOpenInFlight > 0 {
		cb.halfOpenInFlight--
	}
	cb.mu.Unlock()
}

func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	oldState := cb.state
	now := cb.nowFunc()
	var notify func(State)
	var notifyState State
	var seq uint64

	switch cb.state {
	case StateHalfOpen:
		if cb.halfOpenInFlight > 0 {
			cb.halfOpenInFlight--
		}
		cb.consecutiveSuccesses++
		if cb.consecutiveSuccesses >= cb.successThreshold {
			cb.state = StateClosed
			cb.failureCount = 0
			cb.consecutiveSuccesses = 0
			cb.halfOpenInFlight = 0
			cb.lastStateChange = now
			if cb.onStateChange != nil && cb.state != oldState {
				cb.notifySeq++
				seq = cb.notifySeq
				notify = cb.onStateChange
				notifyState = cb.state
			}
		}
	case StateClosed:
		cb.failureCount = 0
	case StateOpen:
	}
	cb.mu.Unlock()

	cb.dispatchStateChange(notify, notifyState, seq)
}

func (cb *CircuitBreaker) RecordFailure() {
	_ = cb.recordFailure()
}

func (cb *CircuitBreaker) recordFailure() bool {
	cb.mu.Lock()
	oldState := cb.state
	now := cb.nowFunc()
	var notify func(State)
	var notifyState State
	var seq uint64
	tripped := false

	switch cb.state {
	case StateClosed:
		cb.failureCount++
		if cb.failureCount >= cb.failureThreshold {
			cb.state = StateOpen
			cb.consecutiveSuccesses = 0
			cb.halfOpenInFlight = 0
			cb.lastStateChange = now
			tripped = oldState != StateOpen
			if cb.onStateChange != nil && tripped {
				cb.notifySeq++
				seq = cb.notifySeq
				notify = cb.onStateChange
				notifyState = cb.state
			}
		}
	case StateHalfOpen:
		cb.state = StateOpen
		cb.consecutiveSuccesses = 0
		cb.halfOpenInFlight = 0
		cb.lastStateChange = now
		tripped = oldState != StateOpen
		if cb.onStateChange != nil && tripped {
			cb.notifySeq++
			seq = cb.notifySeq
			notify = cb.onStateChange
			notifyState = cb.state
		}
	case StateOpen:
		cb.lastStateChange = now
	}
	cb.mu.Unlock()

	cb.dispatchStateChange(notify, notifyState, seq)
	return tripped
}

func (cb *CircuitBreaker) PeekState() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	oldState := cb.state
	now := cb.nowFunc()
	var notify func(State)
	var notifyState State
	var seq uint64

	if cb.state == StateOpen && now.Sub(cb.lastStateChange) >= cb.resetTimeout {
		cb.state = StateHalfOpen
		cb.consecutiveSuccesses = 0
		cb.halfOpenInFlight = 0
		cb.lastStateChange = now
		if cb.onStateChange != nil && cb.state != oldState {
			cb.notifySeq++
			seq = cb.notifySeq
			notify = cb.onStateChange
			notifyState = cb.state
		}
	}
	st := cb.state
	cb.mu.Unlock()

	cb.dispatchStateChange(notify, notifyState, seq)
	return st
}

func (cb *CircuitBreaker) transitionTo(target State) {
	cb.mu.Lock()
	oldState := cb.state
	cb.state = target
	if target == StateClosed {
		cb.failureCount = 0
	}
	cb.consecutiveSuccesses = 0
	cb.halfOpenInFlight = 0
	cb.lastStateChange = cb.nowFunc()
	var notify func(State)
	var seq uint64
	if cb.onStateChange != nil && cb.state != oldState {
		cb.notifySeq++
		seq = cb.notifySeq
		notify = cb.onStateChange
	}
	cb.mu.Unlock()

	cb.dispatchStateChange(notify, target, seq)
}

func (cb *CircuitBreaker) Trip() {
	cb.transitionTo(StateOpen)
}

func (cb *CircuitBreaker) Reset() {
	cb.transitionTo(StateClosed)
}

func (cb *CircuitBreaker) Stats() (state State, failures int, successes int) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state, cb.failureCount, cb.consecutiveSuccesses
}
