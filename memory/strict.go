package memory

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	ratelimit "github.com/faustbrian/go-rate-limit/v3"
)

// AdmitStrict uses context-interruptible shard locking and rechecks cancellation
// after acquisition before mutation. Clock rollback is clamped per key. Strict
// fixed/sliding policies reject a same-ID period change rather than reinterpret
// retained usage; capacity revisions preserve consumption.
func (store *Store) AdmitStrict(ctx context.Context, request ratelimit.Request) (ratelimit.Decision, error) {
	if store == nil || len(store.shards) == 0 {
		return ratelimit.Decision{}, fmt.Errorf("%w: backend is nil or uninitialized", ratelimit.ErrInvalidPolicy)
	}
	if nilInterface(ctx) {
		return ratelimit.Decision{}, fmt.Errorf("%w: context is required", ratelimit.ErrInvalidRequest)
	}
	if err := request.Validate(); err != nil {
		return ratelimit.Decision{}, err
	}
	if err := strictContext(ctx); err != nil {
		return ratelimit.Decision{}, err
	}
	if store.closed.Load() {
		return ratelimit.Decision{}, ratelimit.ErrUnavailable
	}
	if request.Policy.Algorithm() == ratelimit.Concurrency {
		return ratelimit.Decision{}, ratelimit.ErrUnsupported
	}
	request.Now = request.Now.Truncate(time.Microsecond).UTC()
	key := stateKey(request)
	target := store.shardFor(key)
	switch err := target.mu.LockContext(ctx); err {
	case nil:
		defer target.mu.Unlock()
	default:
		return ratelimit.Decision{}, strictError(ctx, err)
	}
	if err := ctx.Err(); err != nil { //nolint:nilaway // nilInterface rejected a nil ctx at the top of this method.
		return ratelimit.Decision{}, strictError(ctx, err)
	}
	effective := request.Now
	if current := target.states[key]; current != nil {
		if (request.Policy.Algorithm() == ratelimit.FixedWindow || request.Policy.Algorithm() == ratelimit.SlidingWindow) &&
			current.windowPeriod != 0 && current.windowPeriod != request.Policy.Period() {
			return ratelimit.Decision{}, ratelimit.ErrCorrupt
		}
		if current.lastSeen.After(effective) {
			effective = current.lastSeen
		}
	}
	if err := validateStrictEffectiveRange(effective, request.Policy.Period()); err != nil {
		return ratelimit.Decision{}, err
	}
	decision, err := target.admitLocked(key, request)
	if current := target.states[key]; current != nil {
		effective = current.lastSeen
	}
	return strictDecisionResult(decision, err, effective)
}

// AcquireStrict validates and waits with the caller context, then rechecks it
// under the lock. Expired leases are pruned using the effective request clock;
// idempotent active retries preserve original ownership and expiry.
func (store *Store) AcquireStrict(ctx context.Context, request ratelimit.LeaseRequest) (ratelimit.Lease, ratelimit.Decision, error) {
	if store == nil || len(store.shards) == 0 {
		return ratelimit.Lease{}, ratelimit.Decision{}, fmt.Errorf("%w: backend is nil or uninitialized", ratelimit.ErrInvalidPolicy)
	}
	if nilInterface(ctx) {
		return ratelimit.Lease{}, ratelimit.Decision{}, fmt.Errorf("%w: context is required", ratelimit.ErrInvalidRequest)
	}
	if err := request.Validate(); err != nil {
		return ratelimit.Lease{}, ratelimit.Decision{}, err
	}
	if err := strictContext(ctx); err != nil {
		return ratelimit.Lease{}, ratelimit.Decision{}, err
	}
	if store.closed.Load() {
		return ratelimit.Lease{}, ratelimit.Decision{}, ratelimit.ErrUnavailable
	}
	request.Request.Now = request.Request.Now.Truncate(time.Microsecond).UTC()
	key := stateKey(request.Request)
	target := store.shardFor(key)
	switch err := target.mu.LockContext(ctx); err {
	case nil:
		defer target.mu.Unlock()
	default:
		return ratelimit.Lease{}, ratelimit.Decision{}, strictError(ctx, err)
	}
	if err := ctx.Err(); err != nil { //nolint:nilaway // nilInterface rejected a nil ctx at the top of this method.
		return ratelimit.Lease{}, ratelimit.Decision{}, strictError(ctx, err)
	}
	effective := request.Request.Now
	if current := target.states[key]; current != nil && current.lastSeen.After(effective) {
		effective = current.lastSeen
	}
	if err := validateStrictEffectiveRange(effective, request.Request.Policy.LeaseDuration()); err != nil {
		return ratelimit.Lease{}, ratelimit.Decision{}, err
	}
	lease, decision, err := target.acquireLocked(key, request)
	if current := target.states[key]; current != nil {
		effective = current.lastSeen
	}
	return strictLeaseResult(lease, decision, err, effective)
}

func strictDecisionResult(decision ratelimit.Decision, err error, effective time.Time) (ratelimit.Decision, error) {
	if timeErr := validateStrictDecisionTime(decision, effective); timeErr != nil {
		return ratelimit.Decision{}, timeErr
	}
	return decision, err
}

func strictLeaseResult(lease ratelimit.Lease, decision ratelimit.Decision, err error, effective time.Time) (ratelimit.Lease, ratelimit.Decision, error) {
	if timeErr := validateStrictLeaseTime(lease, decision, effective); timeErr != nil {
		return ratelimit.Lease{}, ratelimit.Decision{}, timeErr
	}
	return lease, decision, err
}

// ReleaseStrict releases one lease with explicit cancellation outcomes.
func (store *Store) ReleaseStrict(ctx context.Context, lease ratelimit.Lease) error {
	if store == nil || len(store.shards) == 0 {
		return fmt.Errorf("%w: backend is nil or uninitialized", ratelimit.ErrInvalidPolicy)
	}
	if nilInterface(ctx) {
		return fmt.Errorf("%w: context is required", ratelimit.ErrInvalidRequest)
	}
	if lease.ID == "" || lease.PolicyID == "" || lease.Key.String() == "" || lease.Cost == 0 || lease.ExpiresAt.IsZero() {
		return ratelimit.ErrInvalidRequest
	}
	if err := strictContext(ctx); err != nil {
		return err
	}
	if store.closed.Load() {
		return ratelimit.ErrUnavailable
	}
	key := lease.PolicyID + "\x00" + lease.Key.String()
	target := store.shardFor(key)
	if err := target.mu.LockContext(ctx); err != nil {
		return strictError(ctx, err)
	}
	defer target.mu.Unlock()
	if err := ctx.Err(); err != nil { //nolint:nilaway // nilInterface rejected a nil ctx at the top of this method.
		return strictError(ctx, err)
	}
	return target.releaseLocked(lease)
}

func nilInterface(value any) bool {
	if value == nil {
		return true
	}
	current := reflect.ValueOf(value)
	switch current.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return current.IsNil()
	case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128, reflect.Array, reflect.String,
		reflect.Struct, reflect.UnsafePointer:
		fallthrough
	default:
		return false
	}
}

func strictContext(ctx context.Context) error {
	if ctx.Err() == context.Canceled {
		return ratelimit.CanceledOutcome()
	}
	if ctx.Err() == context.DeadlineExceeded {
		return ratelimit.DeadlineOutcome()
	}
	return nil
}

func strictError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) || ctx.Err() == context.Canceled {
		return ratelimit.CanceledOutcome()
	}
	if errors.Is(err, context.DeadlineExceeded) || ctx.Err() == context.DeadlineExceeded {
		return ratelimit.DeadlineOutcome()
	}
	return err
}

func validateStrictDecisionTime(decision ratelimit.Decision, effective time.Time) error {
	if !decision.Reset.IsZero() && decision.Reset.Before(effective) {
		return ratelimit.ErrCorrupt
	}
	return nil
}

func validateStrictEffectiveRange(effective time.Time, duration time.Duration) error {
	const maximumExactMicros = int64(9_007_199_254_740_991)
	micros := effective.UnixMicro()
	durationMicros := duration.Microseconds()
	if micros < -maximumExactMicros || durationMicros <= 0 || micros > maximumExactMicros-durationMicros {
		return ratelimit.ErrOverflow
	}
	return nil
}

func validateStrictLeaseTime(lease ratelimit.Lease, decision ratelimit.Decision, effective time.Time) error {
	if err := validateStrictDecisionTime(decision, effective); err != nil {
		return err
	}
	if !lease.ExpiresAt.IsZero() && (!lease.ExpiresAt.After(effective) || !lease.ExpiresAt.Equal(decision.Reset)) {
		return ratelimit.ErrCorrupt
	}
	return nil
}
