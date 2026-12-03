package httpr

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// CircuitBreakerTransport wraps an underlying http.RoundTripper with a CircuitBreaker.
type CircuitBreakerTransport struct {
	base              http.RoundTripper
	breaker           CircuitBreaker
	classifier        CircuitBreakerClassifier
	slowCallThreshold time.Duration
}

// NewCircuitBreakerTransport creates an http.RoundTripper wrapped with a CircuitBreaker.
func NewCircuitBreakerTransport(base http.RoundTripper, cb CircuitBreaker, classifier CircuitBreakerClassifier) http.RoundTripper {
	return newCircuitBreakerTransport(base, cb, classifier, 0)
}

func newCircuitBreakerTransport(base http.RoundTripper, cb CircuitBreaker, classifier CircuitBreakerClassifier, slowCallThreshold time.Duration) *CircuitBreakerTransport {
	if base == nil {
		base = defaultTransport()
	}
	if classifier == nil {
		classifier = DefaultCircuitBreakerClassifier
	}
	if slowCallThreshold < 0 {
		slowCallThreshold = 0
	}
	return &CircuitBreakerTransport{
		base:              base,
		breaker:           cb,
		classifier:        classifier,
		slowCallThreshold: slowCallThreshold,
	}
}

// RoundTrip executes an HTTP request attempt through the circuit breaker.
// If the circuit breaker rejects the request, ErrCircuitOpen is returned immediately.
// Client cancellations (context.Canceled) and nested ErrCircuitOpen errors are ignored
// so they do not skew circuit breaker statistics.
func (t *CircuitBreakerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var isProbe bool
	var pb probeAwareBreaker

	if t.breaker != nil {
		if aware, ok := t.breaker.(probeAwareBreaker); ok {
			pb = aware
			var err error
			isProbe, err = pb.allowWithProbe()
			if err != nil {
				return nil, err
			}
			if isProbe {
				markHalfOpenProbe(req.Context())
			}
		} else if err := t.breaker.Allow(); err != nil {
			return nil, err
		}
	}

	start := time.Now()
	resp, err := t.base.RoundTrip(req)
	elapsed := time.Since(start)

	if t.breaker != nil {
		if shouldIgnoreBreakerOutcome(req.Context(), err) {
			if isProbe && pb != nil {
				pb.releaseProbe()
			}
			return resp, err
		}

		isSlow := t.slowCallThreshold > 0 && elapsed > t.slowCallThreshold
		if t.classifier(resp, err) || isSlow {
			t.breaker.MarkFailed()
		} else {
			t.breaker.MarkSuccess()
		}
	}

	return resp, err
}

func shouldIgnoreBreakerOutcome(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrCircuitOpen) || errors.Is(err, context.Canceled) {
		return true
	}
	if ctx != nil && errors.Is(ctx.Err(), context.Canceled) {
		return true
	}
	return false
}
