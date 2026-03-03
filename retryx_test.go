package retryx

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDoSuccess(t *testing.T) {
	called := 0
	err := Do(context.Background(), func(ctx context.Context) error {
		called++
		return nil
	},
		WithBaseDelay(1*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if called != 1 {
		t.Fatalf("expected 1 call, got %d", called)
	}
}

func TestDoRetryThenSuccess(t *testing.T) {
	called := 0
	err := Do(context.Background(), func(ctx context.Context) error {
		called++
		if called < 3 {
			return errors.New("temporary")
		}
		return nil
	},
		WithMaxAttempts(5),
		WithBaseDelay(1*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if called != 3 {
		t.Fatalf("expected 3 calls, got %d", called)
	}
}

func TestDoExhausted(t *testing.T) {
	called := 0
	err := Do(context.Background(), func(ctx context.Context) error {
		called++
		return errors.New("always fails")
	},
		WithMaxAttempts(3),
		WithBaseDelay(1*time.Millisecond),
	)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var exhausted *AttemptsExhausted
	if !errors.As(err, &exhausted) {
		t.Fatalf("expected AttemptsExhausted, got %T: %v", err, err)
	}
	if exhausted.Attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", exhausted.Attempts)
	}
	if called != 3 {
		t.Fatalf("expected 3 calls, got %d", called)
	}
}

func TestDoContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	called := 0
	err := Do(ctx, func(ctx context.Context) error {
		called++
		if called == 1 {
			cancel()
		}
		return errors.New("fail")
	},
		WithMaxAttempts(10),
		WithBaseDelay(1*time.Millisecond),
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestBreakerOpens(t *testing.T) {
	breaker := NewBreaker(
		WithBreakerThreshold(3),
		WithBreakerTimeout(1*time.Second),
	)

	fail := errors.New("fail")
	for i := 0; i < 3; i++ {
		_ = breaker.Execute(context.Background(), func(ctx context.Context) error {
			return fail
		})
	}

	err := breaker.Execute(context.Background(), func(ctx context.Context) error {
		return nil
	})
	if !errors.Is(err, BreakerOpen) {
		t.Fatalf("expected BreakerOpen, got %v", err)
	}
}

func TestBreakerHalfOpen(t *testing.T) {
	breaker := NewBreaker(
		WithBreakerThreshold(2),
		WithBreakerTimeout(5*time.Millisecond),
	)

	fail := errors.New("fail")
	for i := 0; i < 2; i++ {
		_ = breaker.Execute(context.Background(), func(ctx context.Context) error {
			return fail
		})
	}

	// Breaker should be open
	if state := breaker.State(); state != "open" {
		t.Fatalf("expected open, got %s", state)
	}

	// Wait for timeout to elapse
	time.Sleep(10 * time.Millisecond)

	// Should now be half-open and allow one call
	if state := breaker.State(); state != "half-open" {
		t.Fatalf("expected half-open, got %s", state)
	}

	// Successful call should close the breaker
	err := breaker.Execute(context.Background(), func(ctx context.Context) error {
		return nil
	})
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if state := breaker.State(); state != "closed" {
		t.Fatalf("expected closed after success, got %s", state)
	}
}

func TestWithRetryIf(t *testing.T) {
	retryable := errors.New("retryable")
	permanent := errors.New("permanent")

	called := 0
	err := Do(context.Background(), func(ctx context.Context) error {
		called++
		if called < 2 {
			return retryable
		}
		return permanent
	},
		WithMaxAttempts(5),
		WithBaseDelay(1*time.Millisecond),
		WithRetryIf(func(err error) bool {
			return errors.Is(err, retryable)
		}),
	)
	if !errors.Is(err, permanent) {
		t.Fatalf("expected permanent error, got %v", err)
	}
	if called != 2 {
		t.Fatalf("expected 2 calls, got %d", called)
	}
}
