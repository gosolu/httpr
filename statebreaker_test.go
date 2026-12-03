package httpr

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCircuitState_String(t *testing.T) {
	tests := []struct {
		state CircuitState
		want  string
	}{
		{CircuitClosed, "closed"},
		{CircuitHalfOpen, "half-open"},
		{CircuitOpen, "open"},
		{CircuitState(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.state.String(); got != tt.want {
			t.Errorf("CircuitState(%d).String() = %q, want %q", tt.state, got, tt.want)
		}
	}
}

func TestStateBreaker_DefaultsAndInvalidOptions(t *testing.T) {
	cfg := DefaultStateBreakerConfig()
	if cfg.FailureThreshold != 5 || cfg.SuccessThreshold != 2 || cfg.OpenTimeout != 30*time.Second {
		t.Fatalf("unexpected default config: %+v", cfg)
	}

	WithFailureThreshold(0)(cfg)
	WithFailureThreshold(-3)(cfg)
	WithSuccessThreshold(0)(cfg)
	WithSuccessThreshold(-1)(cfg)
	WithOpenTimeout(0)(cfg)
	WithOpenTimeout(-time.Second)(cfg)

	if cfg.FailureThreshold != 5 || cfg.SuccessThreshold != 2 || cfg.OpenTimeout != 30*time.Second {
		t.Errorf("invalid options should be ignored, got %+v", cfg)
	}

	b := NewStateBreaker(nil)
	if b.State() != CircuitClosed {
		t.Errorf("expected initial state closed, got %v", b.State())
	}
}

func TestStateBreaker_StateTransitions(t *testing.T) {
	currentTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var transitions []string

	var b *StateBreaker
	b = NewStateBreaker(
		WithFailureThreshold(3),
		WithSuccessThreshold(2),
		WithOpenTimeout(10*time.Second),
		WithOnStateChange(func(from, to CircuitState) {
			// Calling State() inside callback must not deadlock.
			_ = b.State()
			transitions = append(transitions, from.String()+"->"+to.String())
		}),
	)
	b.now = func() time.Time { return currentTime }

	// Two failures followed by a success resets consecutive failure count.
	b.MarkFailed()
	b.MarkFailed()
	b.MarkSuccess()
	if b.State() != CircuitClosed {
		t.Fatalf("expected closed after success reset, got %v", b.State())
	}

	// Three consecutive failures open the circuit.
	b.MarkFailed()
	b.MarkFailed()
	if b.State() != CircuitClosed {
		t.Fatalf("expected still closed at 2 failures, got %v", b.State())
	}
	b.MarkFailed()
	if b.State() != CircuitOpen {
		t.Fatalf("expected open after 3 consecutive failures, got %v", b.State())
	}

	// Requests are rejected while open timeout has not elapsed.
	if err := b.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen while open, got %v", err)
	}

	// Stale completions while open must not close or extend openedAt.
	b.MarkSuccess()
	if b.State() != CircuitOpen {
		t.Fatalf("expected stale MarkSuccess to leave circuit open, got %v", b.State())
	}
	currentTime = currentTime.Add(5 * time.Second)
	b.MarkFailed()

	// Advance past original 10s openTimeout -> effective state is HalfOpen.
	currentTime = currentTime.Add(5 * time.Second)
	if b.State() != CircuitHalfOpen {
		t.Fatalf("expected effective state half-open after openTimeout, got %v", b.State())
	}

	// First caller gets the single probe slot; concurrent caller is rejected.
	isProbe, err := b.allowWithProbe()
	if err != nil || !isProbe {
		t.Fatalf("expected first half-open caller to get probe slot, got isProbe=%v err=%v", isProbe, err)
	}
	if err := b.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected concurrent half-open caller to be rejected, got %v", err)
	}

	// First probe succeeds (1/2) -> still HalfOpen, next probe allowed.
	b.MarkSuccess()
	if b.State() != CircuitHalfOpen {
		t.Fatalf("expected half-open after 1/2 probe successes, got %v", b.State())
	}
	isProbe, err = b.allowWithProbe()
	if err != nil || !isProbe {
		t.Fatalf("expected second probe to be allowed, got isProbe=%v err=%v", isProbe, err)
	}

	// Second probe succeeds (2/2) -> transitions back to Closed.
	b.MarkSuccess()
	if b.State() != CircuitClosed {
		t.Fatalf("expected closed after 2 consecutive probe successes, got %v", b.State())
	}

	wantTransitions := []string{
		"closed->open",
		"open->half-open",
		"half-open->closed",
	}
	if len(transitions) != len(wantTransitions) {
		t.Fatalf("transitions = %v, want %v", transitions, wantTransitions)
	}
	for i, want := range wantTransitions {
		if transitions[i] != want {
			t.Errorf("transition[%d] = %q, want %q", i, transitions[i], want)
		}
	}
}

func TestStateBreaker_HalfOpenFailureReopens(t *testing.T) {
	currentTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := NewStateBreaker(
		WithFailureThreshold(1),
		WithSuccessThreshold(2),
		WithOpenTimeout(5*time.Second),
	)
	b.now = func() time.Time { return currentTime }

	b.MarkFailed()
	if b.State() != CircuitOpen {
		t.Fatalf("expected open, got %v", b.State())
	}

	currentTime = currentTime.Add(5 * time.Second)
	if err := b.Allow(); err != nil {
		t.Fatalf("expected probe allowed, got %v", err)
	}

	// Probe fails -> immediately reopens.
	b.MarkFailed()
	if b.State() != CircuitOpen {
		t.Fatalf("expected circuit reopened on probe failure, got %v", b.State())
	}
	if err := b.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen immediately after reopen, got %v", err)
	}
}

func TestStateBreaker_ProbeCanceledReleasesSlot(t *testing.T) {
	currentTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := NewStateBreaker(
		WithFailureThreshold(1),
		WithSuccessThreshold(1),
		WithOpenTimeout(5*time.Second),
	)
	b.now = func() time.Time { return currentTime }

	// Trip breaker to open, then advance past timeout.
	b.MarkFailed()
	currentTime = currentTime.Add(5 * time.Second)

	var callCount int32
	mock := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		n := atomic.AddInt32(&callCount, 1)
		if n == 1 {
			return nil, context.Canceled
		}
		return stringResponse(http.StatusOK, "recovered"), nil
	})

	rt := NewCircuitBreakerTransport(mock, b, nil)

	// First probe is canceled by caller -> must release probe slot and remain HalfOpen.
	req1, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.com/probe1", nil)
	_, err := rt.RoundTrip(req1)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if b.State() != CircuitHalfOpen {
		t.Fatalf("expected circuit to stay half-open after canceled probe, got %v", b.State())
	}

	// Second probe must be permitted (slot was not leaked) and close the circuit on success.
	req2, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.com/probe2", nil)
	resp, err := rt.RoundTrip(req2)
	if err != nil {
		t.Fatalf("expected second probe to succeed, got %v", err)
	}
	resp.Body.Close()

	if b.State() != CircuitClosed {
		t.Fatalf("expected circuit closed after successful probe, got %v", b.State())
	}
}

func TestClient_WithStateCircuitBreaker_NoRetryOnHalfOpenProbe(t *testing.T) {
	var attempts int32
	mock := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		atomic.AddInt32(&attempts, 1)
		return stringResponse(http.StatusServiceUnavailable, "unavailable"), nil
	})

	client := NewClient(
		WithMaxRetries(3),
		WithTransport(mock),
		WithBackoff(NewConstantBackoff(time.Millisecond)),
		WithStateCircuitBreaker(
			WithFailureThreshold(1),
			WithSuccessThreshold(1),
			WithOpenTimeout(20*time.Millisecond),
		),
	)

	// First call: attempt 1 fails with 503 (opens circuit); retry attempt 2 hits ErrCircuitOpen and halts.
	_, err := client.Get(context.Background(), "http://example.com/trip")
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen on retry after tripping, got %v", err)
	}
	if got := atomic.LoadInt32(&attempts); got != 1 {
		t.Fatalf("expected 1 upstream attempt before tripping, got %d", got)
	}

	// Wait for open timeout so next request is a half-open probe.
	time.Sleep(25 * time.Millisecond)

	// Probe returns 503: Client.Do must execute ONLY 1 attempt without retrying.
	resp, err := client.Get(context.Background(), "http://example.com/probe")
	if err != nil {
		t.Fatalf("expected 503 response without error on single probe, got %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected 503 status, got %d", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&attempts); got != 2 {
		t.Errorf("expected exactly 1 upstream attempt for half-open probe (total 2), got %d", got)
	}
}

func TestStateBreaker_ConcurrentRace(t *testing.T) {
	var b *StateBreaker
	b = NewStateBreaker(
		WithFailureThreshold(3),
		WithSuccessThreshold(2),
		WithOpenTimeout(2*time.Millisecond),
		WithOnStateChange(func(from, to CircuitState) {
			_ = b.State()
		}),
	)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				isProbe, err := b.allowWithProbe()
				if err == nil {
					switch (id + i) % 3 {
					case 0:
						b.MarkFailed()
					case 1:
						b.MarkSuccess()
					default:
						if isProbe {
							b.releaseProbe()
						} else {
							b.MarkSuccess()
						}
					}
				}
				_ = b.State()
			}
		}(g)
	}
	wg.Wait()
}
