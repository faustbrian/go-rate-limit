package ratelimit_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	ratelimit "github.com/faustbrian/go-rate-limit/v4"
	"github.com/faustbrian/go-rate-limit/v4/memory"
)

func ExampleNewStrictService() {
	policy, err := ratelimit.NewPolicy(ratelimit.PolicySpec{
		ID:          "api-requests",
		Revision:    "v1",
		Algorithm:   ratelimit.TokenBucket,
		Capacity:    2,
		Period:      time.Second,
		Consistency: ratelimit.ConsistencyProcessLocal,
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	key, err := ratelimit.NewKey(ratelimit.KeySpec{
		Namespace: "checkout",
		Version:   "v1",
		Subject:   ratelimit.Subject{Kind: "account", Value: "account-123"},
		Hash:      true,
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	backend, err := memory.New(memory.Options{MaxKeys: 1000, Shards: 16})
	if err != nil {
		fmt.Println(err)
		return
	}
	service, err := ratelimit.NewStrictService(backend)
	if err != nil {
		fmt.Println(err)
		return
	}

	decision, err := service.Admit(context.Background(), ratelimit.Request{
		Policy: policy,
		Key:    key,
		Cost:   1,
		Now:    time.Unix(1_000, 0),
	})
	fmt.Println(decision.Allowed, decision.Remaining, err)

	// Output: true 1 <nil>
}

func ExamplePerMinute() {
	policy, policyErr := ratelimit.PerMinute("login", 5)
	key, keyErr := ratelimit.SubjectKey("auth", "account", "account-123")
	if err := errors.Join(policyErr, keyErr); err != nil {
		fmt.Println(err)
		return
	}

	backend, err := memory.New(memory.Options{MaxKeys: 100_000, Shards: 64})
	if err != nil {
		fmt.Println(err)
		return
	}
	limiter, err := ratelimit.NewStrictService(backend)
	if err != nil {
		fmt.Println(err)
		return
	}

	now := time.Unix(1_000, 0)
	for attempt := 1; attempt <= 6; attempt++ {
		decision, err := limiter.Admit(context.Background(), ratelimit.Request{
			Policy: policy, Key: key, Cost: 1, Now: now,
		})
		fmt.Println(attempt, decision.Allowed, err)
	}

	// Output:
	// 1 true <nil>
	// 2 true <nil>
	// 3 true <nil>
	// 4 true <nil>
	// 5 true <nil>
	// 6 false rate limit rejected
}
