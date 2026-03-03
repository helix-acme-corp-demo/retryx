package retryx

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"
)

// Backoff defines a strategy for computing delays between retry attempts.
type Backoff interface {
	// Next returns the duration to wait before the given attempt and whether
	// retrying should continue. Attempt numbering starts at 1.
	Next(attempt int) (time.Duration, bool)
}

// --- Exponential Backoff ---

type exponentialBackoff struct {
	baseDelay   time.Duration
	maxDelay    time.Duration
	maxAttempts int
	multiplier  float64
}

// ExponentialBackoff returns a Backoff that increases delay exponentially with
// jitter. Configure it with WithMaxAttempts, WithBaseDelay, and WithMaxDelay.
func ExponentialBackoff(opts ...Option) Backoff {
	cfg := defaultConfig()
	for _, o := range opts {
		o.apply(cfg)
	}
	return &exponentialBackoff{
		baseDelay:   cfg.baseDelay,
		maxDelay:    cfg.maxDelay,
		maxAttempts: cfg.maxAttempts,
		multiplier:  2.0,
	}
}

func (b *exponentialBackoff) Next(attempt int) (time.Duration, bool) {
	if attempt >= b.maxAttempts {
		return 0, false
	}
	delay := float64(b.baseDelay) * math.Pow(b.multiplier, float64(attempt-1))
	if delay > float64(b.maxDelay) {
		delay = float64(b.maxDelay)
	}
	// Add jitter: uniform random in [delay/2, delay)
	jitter := delay/2 + rand.Float64()*(delay/2)
	return time.Duration(jitter), true
}

// --- Circuit Breaker ---

type breakerState int

const (
	stateClosed   breakerState = iota
	stateOpen
	stateHalfOpen
)

// BreakerOpen is returned when the circuit breaker is open and refuses to
// execute the function.
var BreakerOpen = errors.New("circuit breaker is open")

// Breaker implements the circuit breaker pattern. It tracks consecutive
// failures and stops executing functions when the failure threshold is reached.
// After a timeout period it transitions to half-open state and allows a single
// probe call through.
type Breaker struct {
	mu          sync.Mutex
	state       breakerState
	failures    int
	threshold   int
	timeout     time.Duration
	lastFailure time.Time
}

// NewBreaker creates a Breaker with the given options. Use WithBreakerThreshold
// and WithBreakerTimeout to configure it.
func NewBreaker(opts ...Option) *Breaker {
	cfg := defaultConfig()
	for _, o := range opts {
		o.apply(cfg)
	}
	return &Breaker{
		threshold: cfg.breakerThreshold,
		timeout:   cfg.breakerTimeout,
	}
}

// Execute runs fn if the breaker allows it. It returns BreakerOpen when the
// circuit is open.
func (b *Breaker) Execute(ctx context.Context, fn func(ctx context.Context) error) error {
	if !b.allow() {
		return BreakerOpen
	}
	err := fn(ctx)
	b.record(err)
	return err
}

func (b *Breaker) allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case stateClosed:
		return true
	case stateOpen:
		if time.Since(b.lastFailure) > b.timeout {
			b.state = stateHalfOpen
			return true
		}
		return false
	case stateHalfOpen:
		return true
	}
	return false
}

func (b *Breaker) record(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if err == nil {
		b.failures = 0
		b.state = stateClosed
		return
	}

	b.failures++
	b.lastFailure = time.Now()
	if b.failures >= b.threshold {
		b.state = stateOpen
	}
}

// State returns the current breaker state as a string: "closed", "open", or
// "half-open".
func (b *Breaker) State() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case stateClosed:
		return "closed"
	case stateOpen:
		if time.Since(b.lastFailure) > b.timeout {
			return "half-open"
		}
		return "open"
	case stateHalfOpen:
		return "half-open"
	}
	return "unknown"
}

// --- Error Types ---

// AttemptsExhausted is returned by Do when all retry attempts have been used.
type AttemptsExhausted struct {
	Last     error
	Attempts int
}

func (e *AttemptsExhausted) Error() string {
	return fmt.Sprintf("all %d attempts exhausted: %v", e.Attempts, e.Last)
}

func (e *AttemptsExhausted) Unwrap() error {
	return e.Last
}

// --- Options ---

type config struct {
	maxAttempts      int
	baseDelay        time.Duration
	maxDelay         time.Duration
	breaker          *Breaker
	retryIf          func(error) bool
	breakerThreshold int
	breakerTimeout   time.Duration
}

func defaultConfig() *config {
	return &config{
		maxAttempts:      3,
		baseDelay:        100 * time.Millisecond,
		maxDelay:         10 * time.Second,
		breakerThreshold: 5,
		breakerTimeout:   30 * time.Second,
	}
}

// Option configures retry and breaker behaviour.
type Option interface {
	apply(c *config)
}

type optionFunc func(c *config)

func (f optionFunc) apply(c *config) { f(c) }

// WithMaxAttempts sets the maximum number of attempts (including the initial call).
func WithMaxAttempts(n int) Option {
	return optionFunc(func(c *config) { c.maxAttempts = n })
}

// WithBaseDelay sets the initial delay between retries.
func WithBaseDelay(d time.Duration) Option {
	return optionFunc(func(c *config) { c.baseDelay = d })
}

// WithMaxDelay sets the upper bound on the delay between retries.
func WithMaxDelay(d time.Duration) Option {
	return optionFunc(func(c *config) { c.maxDelay = d })
}

// WithBreaker attaches a circuit breaker to the retry loop.
func WithBreaker(b *Breaker) Option {
	return optionFunc(func(c *config) { c.breaker = b })
}

// WithRetryIf sets a predicate that decides whether an error is retryable.
func WithRetryIf(fn func(error) bool) Option {
	return optionFunc(func(c *config) { c.retryIf = fn })
}

// WithBreakerThreshold sets the number of consecutive failures before the
// breaker opens.
func WithBreakerThreshold(n int) Option {
	return optionFunc(func(c *config) { c.breakerThreshold = n })
}

// WithBreakerTimeout sets how long the breaker stays open before transitioning
// to half-open.
func WithBreakerTimeout(d time.Duration) Option {
	return optionFunc(func(c *config) { c.breakerTimeout = d })
}

// --- Do ---

// Do executes fn and retries it on error using exponential backoff with jitter.
// It respects context cancellation and an optional circuit breaker.
func Do(ctx context.Context, fn func(ctx context.Context) error, opts ...Option) error {
	cfg := defaultConfig()
	for _, o := range opts {
		o.apply(cfg)
	}

	backoff := ExponentialBackoff(
		WithMaxAttempts(cfg.maxAttempts),
		WithBaseDelay(cfg.baseDelay),
		WithMaxDelay(cfg.maxDelay),
	)

	var lastErr error
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		if cfg.breaker != nil {
			lastErr = cfg.breaker.Execute(ctx, fn)
		} else {
			lastErr = fn(ctx)
		}

		if lastErr == nil {
			return nil
		}

		if cfg.retryIf != nil && !cfg.retryIf(lastErr) {
			return lastErr
		}

		delay, ok := backoff.Next(attempt)
		if !ok {
			return &AttemptsExhausted{Last: lastErr, Attempts: attempt}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}
