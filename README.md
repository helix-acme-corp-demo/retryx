# retryx

Robust retry logic with exponential backoff, jitter, and circuit breaker pattern for Go. Built for resilient microservice communication.

Transient failures are inevitable in distributed systems — network timeouts, service restarts, temporary overloads. This library provides battle-tested retry logic with exponential backoff and jitter to handle these gracefully. The built-in circuit breaker prevents cascade failures by stopping retries when a downstream service is unhealthy.

Use `retryx` for HTTP client calls, database operations, message queue publishing, RPC calls, and any operation that may transiently fail. The `Do()` function handles the retry loop with configurable backoff, while `Breaker` adds circuit breaker protection. Both can be combined for defense-in-depth resilience.

## Installation

```bash
go get github.com/helix-acme-corp-demo/retryx
```

## Quick Start

```go
err := retryx.Do(ctx, func(ctx context.Context) error {
    return callExternalService(ctx)
},
    retryx.WithMaxAttempts(5),
    retryx.WithBaseDelay(100*time.Millisecond),
    retryx.WithMaxDelay(5*time.Second),
)
```

## API Reference

### Functions

- `Do(ctx, fn, opts...) error` — Retry fn with exponential backoff
- `ExponentialBackoff(opts...) Backoff` — Create a backoff strategy
- `NewBreaker(opts...) *Breaker` — Create a circuit breaker

### Types

- `Backoff` — Interface for backoff strategies
- `Breaker` — Circuit breaker (closed → open → half-open)
- `AttemptsExhausted` — Error returned when all retries fail

### Options

- `WithMaxAttempts(n)` — Maximum retry attempts (default: 3)
- `WithBaseDelay(d)` — Initial delay between retries (default: 100ms)
- `WithMaxDelay(d)` — Maximum delay cap (default: 10s)
- `WithBreaker(b)` — Attach a circuit breaker
- `WithRetryIf(fn)` — Only retry if predicate returns true
- `WithBreakerThreshold(n)` — Failures before breaker opens (default: 5)
- `WithBreakerTimeout(d)` — Time before breaker tries half-open (default: 30s)

## Circuit Breaker

```go
breaker := retryx.NewBreaker(
    retryx.WithBreakerThreshold(5),
    retryx.WithBreakerTimeout(30*time.Second),
)

err := retryx.Do(ctx, func(ctx context.Context) error {
    return callService(ctx)
},
    retryx.WithBreaker(breaker),
    retryx.WithMaxAttempts(3),
)
```

## License

MIT
