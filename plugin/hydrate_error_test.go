package plugin

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sethvargo/go-retry"
)

// retryNamedHydrate converts retryConfig.MaxAttempts (int64) to a uint64
// retry count. It used to guard that conversion with `!= 0` instead of
// `> 0`, so a negative MaxAttempts wrapped to a near-infinite uint64
// instead of falling back to the documented default of 10.
//
// This drives retryNamedHydrate directly with MaxAttempts: -1 and a
// hydrate function that always reports a retryable error, capping the
// hydrate function's own failure count well above 10 so the test cannot
// hang even if the guard regresses - it just proves the retry count stays
// near the default instead of running away.
func TestRetryNamedHydrateNegativeMaxAttemptsUsesDefault(t *testing.T) {
	const bailOutAfter = 30 // far above the documented default of 10

	d := &QueryData{Table: &Table{Name: "t", Plugin: &Plugin{Name: "p"}}}
	hydrateData := &HydrateData{}

	attempts := 0
	hydrate := newNamedHydrateFunc(func(ctx context.Context, d *QueryData, h *HydrateData) (interface{}, error) {
		attempts++
		if attempts >= bailOutAfter {
			// stop the loop regardless of the guard, so this test cannot hang
			return "ok", nil
		}
		return nil, errors.New("transient error")
	})

	retryConfig := &RetryConfig{
		MaxAttempts:      -1,
		BackoffAlgorithm: "Constant",
		RetryInterval:    1, // ms - keep this test fast
		ShouldRetryErrorFunc: func(context.Context, *QueryData, *HydrateData, error) bool {
			return true
		},
	}

	_, _ = retryNamedHydrate(context.Background(), d, hydrateData, hydrate, retryConfig)

	// go-retry's WithMaxRetries allows the initial attempt plus up to
	// MaxAttempts retries, so the default of 10 means exactly 11 calls.
	const expectedAttempts = 11
	if attempts != expectedAttempts {
		t.Fatalf("expected retryNamedHydrate to fall back to the default of 10 retries for a negative MaxAttempts (%d calls), got %d attempts", expectedAttempts, attempts)
	}
}

// RetryConfig.MaxDuration (seconds) stops further retries once it has passed, but must not cancel
// a hydrate call that is still running (go-retry v0.7.0 dropped WithMaxDuration for a context timeout,
// which would).
func TestWithMaxDurationStopsRetryingAfterTimeout(t *testing.T) {
	backoff := withMaxDuration(time.Second, retry.NewConstant(time.Hour))

	wait, stop := backoff(0)
	if stop {
		t.Fatal("expected the first retry to be allowed")
	}
	if wait <= 0 || wait > time.Second {
		t.Fatalf("expected the wait to be capped at the time remaining (<= 1s), got %s", wait)
	}

	time.Sleep(1100 * time.Millisecond)
	if _, stop = backoff(1); !stop {
		t.Fatal("expected retrying to stop once the max duration has passed")
	}
}

func TestRetryNamedHydrateMaxDurationDoesNotCancelCallInFlight(t *testing.T) {
	d := &QueryData{Table: &Table{Name: "t", Plugin: &Plugin{Name: "p"}}}

	calls := 0
	hydrate := newNamedHydrateFunc(func(ctx context.Context, d *QueryData, h *HydrateData) (interface{}, error) {
		calls++
		// outlasts the 1 second max duration; the call must still finish with a live context
		time.Sleep(1100 * time.Millisecond)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("transient error")
	})

	retryConfig := &RetryConfig{
		MaxAttempts:      10,
		BackoffAlgorithm: "Constant",
		RetryInterval:    1,
		MaxDuration:      1, // seconds
		ShouldRetryErrorFunc: func(context.Context, *QueryData, *HydrateData, error) bool {
			return true
		},
	}

	_, err := retryNamedHydrate(context.Background(), d, &HydrateData{}, hydrate, retryConfig)
	if calls != 1 {
		t.Fatalf("expected the call to run once and no retry after the max duration, got %d calls", calls)
	}
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the hydrate error, not a context error, got %v", err)
	}
}

// go-retry v0.6.0 changed NewFibonacci from 1, 2, 3, 5 to 1, 1, 2, 3 times the interval. The SDK
// keeps the earlier waits, so the default retry window does not shrink.
func TestGetBackoffFibonacciSequence(t *testing.T) {
	backoff, err := getBackoff(&RetryConfig{BackoffAlgorithm: "Fibonacci", RetryInterval: 100})
	if err != nil {
		t.Fatal(err)
	}

	wantMs := []int{100, 200, 300, 500, 800, 1300}
	for attempt, ms := range wantMs {
		want := time.Duration(ms) * time.Millisecond
		got, stop := backoff(uint64(attempt))
		if stop || got != want {
			t.Fatalf("attempt %d: expected %s, got %s (stop %v)", attempt, want, got, stop)
		}
	}
}
