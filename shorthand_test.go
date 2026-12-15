package ratelimit_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	ratelimit "github.com/faustbrian/go-rate-limit/v3"
	"github.com/faustbrian/go-rate-limit/v3/memory"
)

func TestPerPeriodShorthandsBuildFailClosedLocalTokenBuckets(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name     string
		build    func(string, uint64) (ratelimit.Policy, error)
		period   time.Duration
		revision string
	}{
		{name: "second", build: ratelimit.PerSecond, period: time.Second, revision: "per-second-5"},
		{name: "minute", build: ratelimit.PerMinute, period: time.Minute, revision: "per-minute-5"},
		{name: "hour", build: ratelimit.PerHour, period: time.Hour, revision: "per-hour-5"},
		{name: "day", build: ratelimit.PerDay, period: 24 * time.Hour, revision: "per-day-5"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			policy, err := test.build("login", 5)
			if err != nil {
				t.Fatalf("shorthand error = %v", err)
			}
			if policy.ID() != "login" || policy.Revision() != test.revision ||
				policy.Algorithm() != ratelimit.TokenBucket || policy.Period() != test.period ||
				policy.Capacity() != 5 || policy.Burst() != 0 || policy.Limit() != 5 || policy.MaxCost() != 5 ||
				policy.FailureMode() != ratelimit.FailClosed ||
				policy.Consistency() != ratelimit.ConsistencyProcessLocal {
				t.Fatalf("policy = %s/%s/%s period=%s capacity=%d burst=%d maxCost=%d failure=%d consistency=%s",
					policy.ID(), policy.Revision(), policy.Algorithm(), policy.Period(), policy.Capacity(),
					policy.Burst(), policy.MaxCost(), policy.FailureMode(), policy.Consistency())
			}

			assertAdmitsLimitPerPeriod(t, policy, 5)
		})
	}
}

func assertAdmitsLimitPerPeriod(t *testing.T, policy ratelimit.Policy, n int) {
	t.Helper()

	key, err := ratelimit.SubjectKey("auth", "account", "account-123")
	if err != nil {
		t.Fatal(err)
	}
	backend, err := memory.New(memory.Options{MaxKeys: 10, Shards: 1})
	if err != nil {
		t.Fatal(err)
	}
	service, err := ratelimit.NewStrictService(backend)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1_000, 0)
	admit := func(now time.Time) (ratelimit.Decision, error) {
		return service.Admit(context.Background(), ratelimit.Request{Policy: policy, Key: key, Cost: 1, Now: now})
	}

	for attempt := 1; attempt <= n; attempt++ {
		if decision, err := admit(start); err != nil || !decision.Allowed {
			t.Fatalf("attempt %d = %+v, %v; want allowed", attempt, decision, err)
		}
	}
	decision, err := admit(start)
	if !errors.Is(err, ratelimit.ErrRejected) || decision.Allowed || decision.Remaining != 0 || decision.RetryAfter <= 0 {
		t.Fatalf("attempt %d = %+v, %v; want rejected with a retry delay", n+1, decision, err)
	}

	oneUnit := start.Add(policy.Period() / time.Duration(n))
	if decision, err := admit(oneUnit); err != nil || !decision.Allowed {
		t.Fatalf("after period/n, attempt 1 = %+v, %v; want allowed", decision, err)
	}
	if _, err := admit(oneUnit); !errors.Is(err, ratelimit.ErrRejected) {
		t.Fatalf("after period/n, attempt 2 error = %v; want ErrRejected", err)
	}

	refilled := oneUnit.Add(policy.Period())
	for attempt := 1; attempt <= n; attempt++ {
		if decision, err := admit(refilled); err != nil || !decision.Allowed {
			t.Fatalf("after one period, attempt %d = %+v, %v; want allowed", attempt, decision, err)
		}
	}
	if _, err := admit(refilled); !errors.Is(err, ratelimit.ErrRejected) {
		t.Fatalf("after one period, attempt %d error = %v; want ErrRejected", n+1, err)
	}
}

func TestPerPeriodShorthandsRejectInvalidInputs(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name  string
		build func(string, uint64) (ratelimit.Policy, error)
		id    string
		n     uint64
	}{
		{name: "zero limit", build: ratelimit.PerMinute, id: "login", n: 0},
		{name: "empty id", build: ratelimit.PerSecond, id: "", n: 1},
		{name: "unsafe id", build: ratelimit.PerHour, id: "login\nprincipal", n: 1},
		{name: "oversized id", build: ratelimit.PerMinute, id: strings.Repeat("a", ratelimit.MaxPolicyIDBytes+1), n: 1},
		{name: "limit beyond exact range", build: ratelimit.PerDay, id: "login", n: 1 << 40},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			policy, err := test.build(test.id, test.n)
			if !errors.Is(err, ratelimit.ErrInvalidPolicy) || policy.ID() != "" {
				t.Fatalf("policy = %q, error = %v; want zero policy and ErrInvalidPolicy", policy.ID(), err)
			}
		})
	}
}

func TestPerPeriodShorthandsAcceptLargestExactLimit(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name  string
		build func(string, uint64) (ratelimit.Policy, error)
		max   uint64
	}{
		{name: "second", build: ratelimit.PerSecond, max: 9_007_199_254},
		{name: "minute", build: ratelimit.PerMinute, max: 150_119_987},
		{name: "hour", build: ratelimit.PerHour, max: 2_501_999},
		{name: "day", build: ratelimit.PerDay, max: 104_249},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			if policy, err := test.build("login", test.max); err != nil || policy.Limit() != test.max {
				t.Fatalf("n=%d: limit %d, error = %v; want accepted", test.max, policy.Limit(), err)
			}
			if _, err := test.build("login", test.max+1); !errors.Is(err, ratelimit.ErrInvalidPolicy) {
				t.Fatalf("n=%d: error = %v; want ErrInvalidPolicy", test.max+1, err)
			}
		})
	}
}

func TestSubjectKeyHashesVersionOneSubject(t *testing.T) {
	t.Parallel()

	key, err := ratelimit.SubjectKey("auth", "account", "account-123")
	if err != nil {
		t.Fatalf("SubjectKey() error = %v", err)
	}
	want, err := ratelimit.NewKey(ratelimit.KeySpec{
		Namespace: "auth", Version: "v1",
		Subject: ratelimit.Subject{Kind: "account", Value: "account-123"}, Hash: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if key != want || key.SubjectKind() != "account" || strings.Contains(key.String(), "account-123") {
		t.Fatalf("SubjectKey() = %q, want %q without the raw value", key.String(), want.String())
	}

	for _, input := range [][3]string{
		{"Auth", "account", "account-123"},
		{"auth", "", "account-123"},
		{"auth", "account", ""},
		{"auth", "account", strings.Repeat("a", ratelimit.MaxSubjectBytes+1)},
	} {
		if key, err := ratelimit.SubjectKey(input[0], input[1], input[2]); !errors.Is(err, ratelimit.ErrInvalidKey) || key.String() != "" {
			t.Fatalf("SubjectKey(%q, %q, %d bytes) = %q, %v; want ErrInvalidKey", input[0], input[1], len(input[2]), key.String(), err)
		}
	}
}
