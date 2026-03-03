package retryx_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/helix-acme-corp-demo/retryx"
)

func ExampleDo() {
	attempts := 0
	err := retryx.Do(context.Background(), func(ctx context.Context) error {
		attempts++
		if attempts < 3 {
			return errors.New("temporary failure")
		}
		return nil
	},
		retryx.WithMaxAttempts(5),
		retryx.WithBaseDelay(1*time.Millisecond),
	)
	fmt.Println("error:", err)
	fmt.Println("attempts:", attempts)
	// Output:
	// error: <nil>
	// attempts: 3
}

func ExampleBreaker() {
	breaker := retryx.NewBreaker(
		retryx.WithBreakerThreshold(3),
		retryx.WithBreakerTimeout(5*time.Second),
	)

	err := breaker.Execute(context.Background(), func(ctx context.Context) error {
		return nil
	})
	fmt.Println("error:", err)
	// Output: error: <nil>
}
