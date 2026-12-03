package httpr

import (
	"sync"
	"time"
)

// CircuitState represents the operational state of a state-machine circuit breaker.
type CircuitState int

const (
	// CircuitClosed allows all requests through while tracking consecutive failures.
	CircuitClosed CircuitState = iota
	// CircuitHalfOpen permits a single probe request at a time to test upstream recovery.
	CircuitHalfOpen
	// CircuitOpen rejects requests immediately with ErrCircuitOpen until the open timeout elapses.
	CircuitOpen
)

// String returns a human-readable representation of the CircuitState.
func (s CircuitState) String() string {
	switch s {
	case CircuitClosed:
		return "closed"
	case CircuitHalfOpen:
		return "half-open"
	case CircuitOpen:
		return "open"
	default:
		return "unknown"
	}
}

// StateBreakerConfig holds configuration parameters for StateBreaker.
type StateBreakerConfig struct {
	// FailureThreshold is the number of consecutive failures required to open the circuit.
	// Default is 5.
	FailureThreshold int

	// SuccessThreshold is the number of consecutive probe successes in half-open state
	// required to close the circuit again.
	// Default is 2.
	SuccessThreshold int

	// OpenTimeout is how long the circuit stays open before permitting a half-open probe.
	// Default is 30s.
	OpenTimeout time.Duration

	// OnStateChange is an optional callback invoked whenever the circuit transitions
	// between states. It is called outside the breaker's internal mutex.
	OnStateChange func(from, to CircuitState)
}

// StateBreakerOption configures a StateBreakerConfig.
type StateBreakerOption func(*StateBreakerConfig)

// DefaultStateBreakerConfig returns the default settings for StateBreaker.
func DefaultStateBreakerConfig() *StateBreakerConfig {
	return &StateBreakerConfig{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		OpenTimeout:      30 * time.Second,
	}
}

// WithFailureThreshold sets the number of consecutive failures before the circuit opens.
// Non-positive values are ignored.
func WithFailureThreshold(n int) StateBreakerOption {
	return func(c *StateBreakerConfig) {
		if n > 0 {
			c.FailureThreshold = n
		}
	}
}

// WithSuccessThreshold sets the number of consecutive half-open probe successes required
// to close the circuit. Non-positive values are ignored.
func WithSuccessThreshold(n int) StateBreakerOption {
	return func(c *StateBreakerConfig) {
		if n > 0 {
			c.SuccessThreshold = n
		}
	}
}

// WithOpenTimeout sets how long the circuit remains open before allowing a recovery probe.
// Non-positive durations are ignored.
func WithOpenTimeout(d time.Duration) StateBreakerOption {
	return func(c *StateBreakerConfig) {
		if d > 0 {
			c.OpenTimeout = d
		}
	}
}

// WithOnStateChange registers a callback invoked on circuit state transitions.
func WithOnStateChange(fn func(from, to CircuitState)) StateBreakerOption {
	return func(c *StateBreakerConfig) {
		c.OnStateChange = fn
	}
}

// StateBreaker implements a classic 3-state (Closed, Open, HalfOpen) consecutive-failure
// circuit breaker. Unlike SREBreaker, it does not require a minimum request volume window,
// making it well suited for low-to-medium RPS upstreams.
type StateBreaker struct {
	mu                   sync.Mutex
	state                CircuitState
	consecutiveFailures  int
	consecutiveSuccesses int
	openedAt             time.Time
	probeInFlight        bool

	failureThreshold int
	successThreshold int
	openTimeout      time.Duration
	onStateChange    func(from, to CircuitState)
	now              func() time.Time
}

// NewStateBreaker creates a new StateBreaker with optional configuration.
func NewStateBreaker(opts ...StateBreakerOption) *StateBreaker {
	cfg := DefaultStateBreakerConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}

	return &StateBreaker{
		state:            CircuitClosed,
		failureThreshold: cfg.FailureThreshold,
		successThreshold: cfg.SuccessThreshold,
		openTimeout:      cfg.OpenTimeout,
		onStateChange:    cfg.OnStateChange,
		now:              time.Now,
	}
}

// State returns the current effective state of the circuit breaker.
// If the circuit is open and the open timeout has elapsed, it reports CircuitHalfOpen.
func (b *StateBreaker) State() CircuitState {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == CircuitOpen && b.now().Sub(b.openedAt) >= b.openTimeout {
		return CircuitHalfOpen
	}
	return b.state
}

// Allow checks whether a request is allowed to proceed.
// Returns nil if allowed, or ErrCircuitOpen if the circuit is open or a half-open probe
// is already in flight.
func (b *StateBreaker) Allow() error {
	_, err := b.allowWithProbe()
	return err
}

// allowWithProbe checks whether a request may proceed and reports whether it claimed
// the single half-open recovery probe slot.
func (b *StateBreaker) allowWithProbe() (bool, error) {
	b.mu.Lock()
	var notify func(from, to CircuitState)
	var from, to CircuitState

	switch b.state {
	case CircuitClosed:
		b.mu.Unlock()
		return false, nil

	case CircuitOpen:
		if b.now().Sub(b.openedAt) < b.openTimeout {
			b.mu.Unlock()
			return false, ErrCircuitOpen
		}
		from = CircuitOpen
		to = CircuitHalfOpen
		b.state = CircuitHalfOpen
		b.probeInFlight = true
		b.consecutiveSuccesses = 0
		notify = b.onStateChange
		b.mu.Unlock()

		if notify != nil {
			notify(from, to)
		}
		return true, nil

	case CircuitHalfOpen:
		if b.probeInFlight {
			b.mu.Unlock()
			return false, ErrCircuitOpen
		}
		b.probeInFlight = true
		b.mu.Unlock()
		return true, nil

	default:
		b.mu.Unlock()
		return false, nil
	}
}

// MarkSuccess reports a successful attempt to the circuit breaker.
func (b *StateBreaker) MarkSuccess() {
	b.mu.Lock()
	var notify func(from, to CircuitState)
	var from, to CircuitState

	switch b.state {
	case CircuitClosed:
		b.consecutiveFailures = 0

	case CircuitHalfOpen:
		b.probeInFlight = false
		b.consecutiveSuccesses++
		if b.consecutiveSuccesses >= b.successThreshold {
			from = CircuitHalfOpen
			to = CircuitClosed
			b.state = CircuitClosed
			b.consecutiveFailures = 0
			b.consecutiveSuccesses = 0
			notify = b.onStateChange
		}

	case CircuitOpen:
		// Ignore stale completions from requests started before the circuit opened.
	}

	b.mu.Unlock()

	if notify != nil {
		notify(from, to)
	}
}

// MarkFailed reports a failed attempt to the circuit breaker.
func (b *StateBreaker) MarkFailed() {
	b.mu.Lock()
	var notify func(from, to CircuitState)
	var from, to CircuitState

	switch b.state {
	case CircuitClosed:
		b.consecutiveFailures++
		if b.consecutiveFailures >= b.failureThreshold {
			from = CircuitClosed
			to = CircuitOpen
			b.state = CircuitOpen
			b.openedAt = b.now()
			b.consecutiveSuccesses = 0
			notify = b.onStateChange
		}

	case CircuitHalfOpen:
		b.probeInFlight = false
		from = CircuitHalfOpen
		to = CircuitOpen
		b.state = CircuitOpen
		b.openedAt = b.now()
		b.consecutiveSuccesses = 0
		notify = b.onStateChange

	case CircuitOpen:
		// Already open; do not extend openedAt from stale in-flight failures.
	}

	b.mu.Unlock()

	if notify != nil {
		notify(from, to)
	}
}

// releaseProbe releases the in-flight half-open probe slot without altering counters or state.
// This prevents deadlocking the half-open state when a probe request is canceled by the caller.
func (b *StateBreaker) releaseProbe() {
	b.mu.Lock()
	if b.state == CircuitHalfOpen {
		b.probeInFlight = false
	}
	b.mu.Unlock()
}
