package ratelimit

import (
	"fmt"
	"math/bits"
	"strconv"
	"time"
)

const (
	// MaxPolicyIDBytes bounds persisted and observed policy identifiers.
	MaxPolicyIDBytes = 64
	// MaxPolicyRevisionBytes bounds persisted and observed revision identifiers.
	MaxPolicyRevisionBytes = 64
	// MaxConcurrencyLeases bounds active lease entries for one policy and key.
	MaxConcurrencyLeases = 1024
	maxExactInteger      = uint64(9_007_199_254_740_991)
)

// Algorithm identifies the admission algorithm used by a policy.
type Algorithm string

const (
	// TokenBucket refills capacity continuously using integer arithmetic.
	TokenBucket Algorithm = "token_bucket"
	// FixedWindow resets capacity at deterministic period boundaries.
	FixedWindow Algorithm = "fixed_window"
	// SlidingWindow estimates a rolling window using bounded segments.
	SlidingWindow Algorithm = "sliding_window"
	// Concurrency admits weighted work while an explicit lease is held.
	Concurrency Algorithm = "concurrency"
)

// FailureMode controls the decision returned when a backend cannot decide.
type FailureMode uint8

const (
	// FailClosed rejects admission when the backend is unavailable.
	FailClosed FailureMode = iota
	// FailOpen admits non-concurrency work when the backend is unavailable.
	FailOpen
)

// Consistency describes the scope in which a backend enforces a policy.
type Consistency string

const (
	// ConsistencyProcessLocal limits independently inside one process.
	ConsistencyProcessLocal Consistency = "process_local"
	// ConsistencyStrong requires atomic coordination through shared state.
	ConsistencyStrong Consistency = "strong"
)

// PolicySpec contains the immutable inputs used to construct a Policy.
type PolicySpec struct {
	// ID is a stable, non-secret policy identifier.
	ID string
	// Revision changes whenever admission semantics change.
	Revision string
	// Algorithm selects the state transition model.
	Algorithm Algorithm
	// Capacity is the base number of units available per period or lease set.
	Capacity uint64
	// Period controls refill or window duration for non-concurrency policies.
	Period time.Duration
	// Burst adds bounded capacity above Capacity.
	Burst uint64
	// MaxCost bounds the weight of one request; zero defaults to Limit.
	MaxCost uint64
	// FailureMode controls backend outage behavior.
	FailureMode FailureMode
	// Consistency declares the required coordination scope; services do not
	// negotiate or enforce backend capability.
	Consistency Consistency
	// Lease is the maximum concurrency lease duration.
	Lease time.Duration
}

// Policy is an immutable, validated admission policy.
type Policy struct {
	id          string
	revision    string
	algorithm   Algorithm
	capacity    uint64
	period      time.Duration
	burst       uint64
	maxCost     uint64
	failureMode FailureMode
	consistency Consistency
	lease       time.Duration
}

// NewPolicy validates spec and returns an immutable policy; its zero value is
// invalid. IDs and revisions are 1..64 bytes from letters, digits and -_.:.
// The selected period/lease requires positive integral microseconds. Limits and refill
// products must fit the exact integer range shared with Lua. Concurrency cannot
// fail open and has at most MaxConcurrencyLeases units. No backend is contacted.
func NewPolicy(spec PolicySpec) (Policy, error) {
	if !validPolicyIdentifier(spec.ID, MaxPolicyIDBytes) ||
		!validPolicyIdentifier(spec.Revision, MaxPolicyRevisionBytes) ||
		spec.Capacity == 0 {
		return Policy{}, fmt.Errorf("%w: identity and capacity are required", ErrInvalidPolicy)
	}
	limit, carry := bits.Add64(spec.Capacity, spec.Burst, 0)
	if carry != 0 {
		return Policy{}, fmt.Errorf("%w: capacity plus burst exceeds exact arithmetic", ErrInvalidPolicy)
	}
	if limit > maxExactInteger {
		return Policy{}, fmt.Errorf("%w: capacity plus burst exceeds exact arithmetic", ErrInvalidPolicy)
	}
	switch spec.Algorithm {
	case TokenBucket, FixedWindow, SlidingWindow:
		if spec.Period < time.Microsecond || spec.Period%time.Microsecond != 0 {
			return Policy{}, fmt.Errorf("%w: period must use positive microsecond precision", ErrInvalidPolicy)
		}
	case Concurrency:
		if spec.Lease < time.Microsecond || spec.Lease%time.Microsecond != 0 {
			return Policy{}, fmt.Errorf("%w: concurrency lease must use positive microsecond precision", ErrInvalidPolicy)
		}
	default:
		return Policy{}, fmt.Errorf("%w: unknown algorithm", ErrInvalidPolicy)
	}
	periodMicros := uint64(spec.Period.Microseconds()) // #nosec G115 -- non-concurrency periods are validated positive; concurrency never consumes this unused value.
	if spec.Algorithm != Concurrency &&
		limit > maxExactInteger/periodMicros {
		return Policy{}, fmt.Errorf("%w: limit and period exceed exact arithmetic bounds", ErrInvalidPolicy)
	}
	if spec.Algorithm == Concurrency && limit > MaxConcurrencyLeases {
		return Policy{}, fmt.Errorf("%w: concurrency limit exceeds lease budget", ErrInvalidPolicy)
	}
	if spec.MaxCost == 0 {
		spec.MaxCost = limit
	}
	if spec.MaxCost > limit {
		return Policy{}, fmt.Errorf("%w: maximum cost exceeds limit", ErrInvalidPolicy)
	}
	if spec.FailureMode != FailClosed && spec.FailureMode != FailOpen {
		return Policy{}, fmt.Errorf("%w: unknown failure mode", ErrInvalidPolicy)
	}
	if spec.Algorithm == Concurrency && spec.FailureMode == FailOpen {
		return Policy{}, fmt.Errorf("%w: concurrency leases cannot fail open", ErrInvalidPolicy)
	}
	if spec.Consistency == "" {
		spec.Consistency = ConsistencyProcessLocal
	}
	if spec.Consistency != ConsistencyProcessLocal && spec.Consistency != ConsistencyStrong {
		return Policy{}, fmt.Errorf("%w: unknown consistency", ErrInvalidPolicy)
	}
	return Policy{
		id: spec.ID, revision: spec.Revision, algorithm: spec.Algorithm,
		capacity: spec.Capacity, period: spec.Period, burst: spec.Burst,
		maxCost: spec.MaxCost, failureMode: spec.FailureMode,
		consistency: spec.Consistency, lease: spec.Lease,
	}, nil
}

// PerSecond returns a fail-closed, process-local token-bucket policy with
// capacity n, no burst and a one-second period. The bucket holds at most n
// units and refills continuously at one unit every period/n, so any rolling
// period can admit up to about 2n units; for a hard cap per window use NewPolicy
// with FixedWindow or SlidingWindow. The revision is derived from the rate, so
// changing n also changes the revision. It reports ErrInvalidPolicy for an
// invalid id, a zero n, or an n where n × period in microseconds exceeds
// 2^53-1; the largest n is 9,007,199,254.
func PerSecond(id string, n uint64) (Policy, error) {
	return perPeriod(id, n, time.Second, "per-second")
}

// PerMinute is PerSecond with a one-minute period; the largest n is
// 150,119,987.
func PerMinute(id string, n uint64) (Policy, error) {
	return perPeriod(id, n, time.Minute, "per-minute")
}

// PerHour is PerSecond with a one-hour period; the largest n is 2,501,999.
func PerHour(id string, n uint64) (Policy, error) {
	return perPeriod(id, n, time.Hour, "per-hour")
}

// PerDay is PerSecond with a 24-hour period that ignores calendar days and
// daylight-saving changes; the largest n is 104,249.
func PerDay(id string, n uint64) (Policy, error) {
	return perPeriod(id, n, 24*time.Hour, "per-day")
}

func perPeriod(id string, n uint64, period time.Duration, label string) (Policy, error) {
	return NewPolicy(PolicySpec{
		ID:          id,
		Revision:    label + "-" + strconv.FormatUint(n, 10),
		Algorithm:   TokenBucket,
		Capacity:    n,
		Period:      period,
		FailureMode: FailClosed,
		Consistency: ConsistencyProcessLocal,
	})
}

func validPolicyIdentifier(value string, limit int) bool {
	if value == "" || len(value) > limit {
		return false
	}
	for _, char := range value {
		if (char < 'a' || char > 'z') && (char < 'A' || char > 'Z') &&
			(char < '0' || char > '9') && char != '-' && char != '_' &&
			char != '.' && char != ':' {
			return false
		}
	}
	return true
}

// ID returns the stable policy identity.
func (p Policy) ID() string { return p.id }

// Revision returns the immutable policy revision.
func (p Policy) Revision() string { return p.revision }

// Algorithm returns the policy algorithm.
func (p Policy) Algorithm() Algorithm { return p.algorithm }

// Capacity returns base capacity without burst.
func (p Policy) Capacity() uint64 { return p.capacity }

// Period returns the refill or window duration.
func (p Policy) Period() time.Duration { return p.period }

// Burst returns additional bounded capacity.
func (p Policy) Burst() uint64 { return p.burst }

// Limit returns Capacity plus Burst.
func (p Policy) Limit() uint64 { return p.capacity + p.burst }

// MaxCost returns the greatest weight allowed for one operation.
func (p Policy) MaxCost() uint64 { return p.maxCost }

// FailureMode returns the backend outage behavior.
func (p Policy) FailureMode() FailureMode { return p.failureMode }

// Consistency returns the required coordination scope.
func (p Policy) Consistency() Consistency { return p.consistency }

// LeaseDuration returns the concurrency lease duration.
func (p Policy) LeaseDuration() time.Duration { return p.lease }
