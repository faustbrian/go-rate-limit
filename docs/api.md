# Concepts and API

[Documentation index](README.md)

Policy is an immutable value created from PolicySpec. Identity consists of ID
and Revision. Algorithm, Capacity, Burst, Period, MaxCost, FailureMode,
Consistency, and Lease are explicit. Invalid or ambiguous policies are
rejected before backend access. PerSecond, PerMinute, PerHour and PerDay
are shorthands for a fail-closed, process-local TokenBucket with capacity n,
no burst and a Revision such as `per-minute-5` derived from the rate. The
bucket holds at most n units and refills one unit every Period/n, so a rolling
period can admit up to about 2n; use NewPolicy with FixedWindow or
SlidingWindow for a hard cap per window. n × Period in microseconds must not
exceed 2^53-1, so the largest n is 9,007,199,254 for PerSecond, 150,119,987
for PerMinute, 2,501,999 for PerHour and 104,249 for PerDay. SubjectKey is
NewKey with Version `v1` and Hash enabled.

ID and Revision are limited to 64 bytes and the ASCII letters, digits, dash,
underscore, dot, and colon. They are deliberately safe for persistence,
decisions, logs, and controlled metric attributes. They must never contain a
credential, principal, tenant, IP address, or other sensitive value.

Request contains Policy, a validated Key, weighted Cost, and explicit Now.
Cost and time never receive implicit defaults in the core.

Decision reports Allowed, Remaining, Limit, Reset, RetryAfter, Reason,
Backend, and PolicyRevision. Rejection returns the decision together with
ErrRejected. Operational failures use ErrUnavailable, ErrDeadline,
ErrOverflow, or ErrCorrupt. Callers should use errors.Is.

Service applies fail-open or fail-closed policy behavior and emits Observation.
Fail-open returns ReasonFailOpen and is never permitted for concurrency
leases. It applies only to unavailable and deadline errors; corruption and
overflow always fail closed. At most 16 observers may be registered. Observer
panics are contained and cannot alter admission.

NewStrictService accepts only StrictBackend implementations. Its methods
validate complete results, preserve only direct stable backend categories, and
fail closed with ErrOutcomeUnknown when dispatch may have occurred or a backend
returns an unsafe or contradictory result. ErrCanceled identifies cancellation
known to precede dispatch; ErrDeadline preserves deadline compatibility;
ErrOutcomeUnknown is never evidence that retry is safe.

Batch accepts at most 256 requests. AtomicityPerItem validates every item
before execution, then reports each committed decision. All-or-nothing remains
unsupported by these existing per-item methods.

StrictService.Batch additionally returns attempted input indexes and a
StrictBatchError containing ordered BatchItemError values, so partial dispatch
can be reconciled without parsing error strings.

`StrictService.AdmitAtomicBatch` is a separate optional contract requiring a
`StrictAtomicBatchBackend`. It accepts one stable deployment-wide command and
1..16 distinct strong, fail-closed token buckets with a common observation.
Only nil error plus `Allowed` permits protected work. A rejection debits none;
an unknown outcome permits no work and requires the same command and unchanged
ordered policy/key/cost intent for reconciliation. Retry time does not renew
the original decision. Correlation is not authorization; callers must prevent
untrusted callers from selecting another operation's debit command. No fallback
to per-item admission, memory or Valkey is provided. Backend panics and incomplete
or contradictory atomic results become redacted unknown outcomes.

## Callback concurrency and ownership

`StrictService` retains its backend and observers. Successor HTTP, queue, slog,
and OpenTelemetry objects retain the callbacks, sinks, or instruments they use
after construction. The OpenTelemetry constructor invokes the supplied meter
provider only to create its instruments; it retains the returned instruments,
not the provider. Calls are synchronous: blocking blocks the caller, separate
calls may invoke retained collaborators concurrently, no package lock is held
while invoking them, and re-entry is supported when the collaborator itself is
safe. Constructors do not invoke operational callbacks; `NewStrictService`
calls backend `Name` once and retains that immutable value.

HTTP derivation runs `Key`, `Cost`, then `Now`; queue derivation runs `Subject`,
`Cost`, then `Now`. Each reached callback runs at most once. Downstream HTTP
and queue handlers run once only after known admission. Callback inputs and
outputs are borrowed for the call and are not retained. The package retains no
request, message, context, observation, callback result, backend error,
cancellation cause, or downstream result after return.

Callback panics propagate unchanged except that `StrictService` isolates each
observer panic and continues later observers. Direct slog and OpenTelemetry
observer calls propagate sink panics; when registered with `StrictService`,
the service boundary isolates them. Callers own collaborator lifetime and
concurrency safety.

LeaseRequest, LeaseBackend, Service.Acquire, and Service.Release are reserved
for concurrency policies. Lease IDs are bounded and acquisition is
idempotent. Release verifies ID, cost, expiry, policy, key, and backend.

Key is namespaced, versioned, typed, and length bounded. Hash=true persists a
deterministic SHA-256 derivation over namespace, version, kind and value instead
of the raw subject. This is not encryption or anonymity: low-entropy identities
can be guessed. Keep credentials out of subjects and use a deployment-specific
HMAC in a custom key derivation when guessing is a concern.

The authoritative exported declarations are available through:

    go doc -all github.com/faustbrian/go-rate-limit/v3
