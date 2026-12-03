package httpr

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"testing"
)

func TestDefaultRetryPolicy_StatusCodes(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		code      int
		wantRetry bool
	}{
		{code: http.StatusOK, wantRetry: false},
		{code: http.StatusCreated, wantRetry: false},
		{code: http.StatusBadRequest, wantRetry: false},
		{code: http.StatusUnauthorized, wantRetry: false},
		{code: http.StatusForbidden, wantRetry: false},
		{code: http.StatusNotFound, wantRetry: false},
		{code: http.StatusRequestTimeout, wantRetry: true},      // 408
		{code: http.StatusTooManyRequests, wantRetry: true},     // 429
		{code: http.StatusInternalServerError, wantRetry: true}, // 500
		{code: http.StatusNotImplemented, wantRetry: false},     // 501
		{code: http.StatusBadGateway, wantRetry: true},          // 502
		{code: http.StatusServiceUnavailable, wantRetry: true},  // 503
		{code: http.StatusGatewayTimeout, wantRetry: true},      // 504
		{code: 522, wantRetry: true},                            // Cloudflare Connection Timed Out
		{code: 524, wantRetry: true},                            // Cloudflare A Timeout Occurred
	}

	for _, tt := range tests {
		resp := &http.Response{StatusCode: tt.code}
		retry, err := DefaultRetryPolicy(ctx, resp, nil)
		if err != nil {
			t.Errorf("code %d: unexpected error %v", tt.code, err)
		}
		if retry != tt.wantRetry {
			t.Errorf("code %d: got retry=%v, want %v", tt.code, retry, tt.wantRetry)
		}
	}
}

func TestDefaultRetryPolicy_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	resp := &http.Response{StatusCode: http.StatusInternalServerError}
	retry, err := DefaultRetryPolicy(ctx, resp, nil)
	if retry {
		t.Errorf("expected no retry when context is canceled")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled error, got %v", err)
	}

	// Also when err is context.Canceled
	retry, _ = DefaultRetryPolicy(context.Background(), nil, context.Canceled)
	if retry {
		t.Errorf("expected no retry when err is context.Canceled")
	}
}

func TestDefaultRetryPolicy_NetworkErrors(t *testing.T) {
	ctx := context.Background()

	// Transient network error
	opErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	retry, err := DefaultRetryPolicy(ctx, nil, opErr)
	if err != nil || !retry {
		t.Errorf("expected retry on net.OpError, got retry=%v, err=%v", retry, err)
	}

	// Non-transient URL parse error
	urlErr := &url.Error{Op: "parse", URL: "http://[::1]:namedport", Err: errors.New("invalid port")}
	retry, err = DefaultRetryPolicy(ctx, nil, urlErr)
	if err != nil || retry {
		t.Errorf("expected no retry on URL parse error, got retry=%v, err=%v", retry, err)
	}
}

func TestRetryOnStatusCodes(t *testing.T) {
	policy := RetryOnStatusCodes(http.StatusConflict, http.StatusTeapot)

	ctx := context.Background()
	retry, _ := policy(ctx, &http.Response{StatusCode: http.StatusConflict}, nil)
	if !retry {
		t.Errorf("expected retry on 409 Conflict")
	}

	retry, _ = policy(ctx, &http.Response{StatusCode: http.StatusTeapot}, nil)
	if !retry {
		t.Errorf("expected retry on 418 Teapot")
	}

	retry, _ = policy(ctx, &http.Response{StatusCode: http.StatusInternalServerError}, nil)
	if retry {
		t.Errorf("did not expect retry on 500")
	}
}

func TestCombinePolicies(t *testing.T) {
	ctx := context.Background()

	p1 := RetryOnStatusCodes(http.StatusTeapot)
	p2 := RetryOnStatusCodes(http.StatusBadGateway)
	combined := CombinePolicies(p1, p2)

	retry, _ := combined(ctx, &http.Response{StatusCode: http.StatusTeapot}, nil)
	if !retry {
		t.Errorf("expected combined to retry on 418")
	}

	retry, _ = combined(ctx, &http.Response{StatusCode: http.StatusBadGateway}, nil)
	if !retry {
		t.Errorf("expected combined to retry on 502")
	}

	retry, _ = combined(ctx, &http.Response{StatusCode: http.StatusOK}, nil)
	if retry {
		t.Errorf("expected combined not to retry on 200")
	}
}

func TestNeverRetry(t *testing.T) {
	policy := NeverRetry()
	ctx := context.Background()

	retry, err := policy(ctx, &http.Response{StatusCode: http.StatusInternalServerError}, nil)
	if retry || err != nil {
		t.Errorf("NeverRetry returned retry=%v, err=%v", retry, err)
	}
}

func TestRetryOnNetworkErrors_CircuitOpen(t *testing.T) {
	policy := RetryOnNetworkErrors()
	retry, err := policy(context.Background(), nil, ErrCircuitOpen)
	if retry || !errors.Is(err, ErrCircuitOpen) {
		t.Errorf("expected (false, ErrCircuitOpen), got (%v, %v)", retry, err)
	}
}

func TestIsValidIdempotencyKey(t *testing.T) {
	maxKey := make([]byte, 255)
	for i := range maxKey {
		maxKey[i] = 'a'
	}
	tooLongKey := append(append([]byte{}, maxKey...), 'b')

	tests := []struct {
		name string
		key  string
		want bool
	}{
		{name: "empty", key: "", want: false},
		{name: "uuid", key: "550e8400-e29b-41d4-a716-446655440000", want: true},
		{name: "printable bounds", key: "!~", want: true},
		{name: "max length 255", key: string(maxKey), want: true},
		{name: "too long 256", key: string(tooLongKey), want: false},
		{name: "contains space", key: "key with space", want: false},
		{name: "contains control char", key: "key\r\n", want: false},
		{name: "contains DEL", key: "key\x7f", want: false},
		{name: "non-ASCII", key: "key-π", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsValidIdempotencyKey(tt.key); got != tt.want {
				t.Errorf("IsValidIdempotencyKey(%q) = %v, want %v", tt.key, got, tt.want)
			}
		})
	}
}

func TestIsReplaySafe(t *testing.T) {
	if IsReplaySafe(nil) {
		t.Errorf("expected nil request not replay-safe")
	}

	tests := []struct {
		name   string
		method string
		key    string
		want   bool
	}{
		{name: "empty method defaults to GET", method: "", want: true},
		{name: "GET", method: http.MethodGet, want: true},
		{name: "HEAD", method: http.MethodHead, want: true},
		{name: "OPTIONS", method: http.MethodOptions, want: true},
		{name: "TRACE", method: http.MethodTrace, want: true},
		{name: "PUT", method: http.MethodPut, want: true},
		{name: "DELETE", method: http.MethodDelete, want: true},
		{name: "POST without key", method: http.MethodPost, want: false},
		{name: "POST with valid key", method: http.MethodPost, key: "req-123", want: true},
		{name: "POST with invalid key", method: http.MethodPost, key: "bad key", want: false},
		{name: "PATCH without key", method: http.MethodPatch, want: false},
		{name: "PATCH with valid key", method: http.MethodPatch, key: "patch-1", want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{
				Method: tt.method,
				Header: make(http.Header),
			}
			if tt.key != "" {
				req.Header.Set("Idempotency-Key", tt.key)
			}
			if got := IsReplaySafe(req); got != tt.want {
				t.Errorf("IsReplaySafe(%s, key=%q) = %v, want %v", tt.method, tt.key, got, tt.want)
			}
		})
	}
}
