# rate-limit

[![CI](https://github.com/faustbrian/go-rate-limit/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/faustbrian/go-rate-limit/actions/workflows/ci.yml)
[![CodeQL](https://img.shields.io/badge/CodeQL-required-blue)](https://github.com/faustbrian/go-rate-limit/actions/workflows/ci.yml)
[![Mutation](https://img.shields.io/badge/mutation-local_and_scheduled-blue)](CONTRIBUTING.md#verification)
[![Documentation](https://img.shields.io/badge/docs-structural_checks_in_CI-blue)](docs/)
[![Go Reference](https://pkg.go.dev/badge/github.com/faustbrian/go-rate-limit/v4.svg)](https://pkg.go.dev/github.com/faustbrian/go-rate-limit/v4)
[![Release](https://img.shields.io/github/v/release/faustbrian/go-rate-limit?sort=semver)](https://github.com/faustbrian/go-rate-limit/releases)
[![Go](https://img.shields.io/badge/go-1.27.0-00ADD8?logo=go)](https://go.dev/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Transport-neutral inbound rate limiting for Go applications. The package
provides deterministic token-bucket, fixed-window, bounded sliding-counter,
and concurrency-lease policies with memory, native Valkey, and native
PostgreSQL backends.

The module lifecycle is **active** and its API maturity is **stable**. Go
1.27.0 remains the minimum supported Go version. CI uses the patched Go
1.27.3 runtime; applications should use the latest supported Go security patch.
The module path is `github.com/faustbrian/go-rate-limit/v4`. The PostgreSQL
`GoMigration` adapter returns a `go-migrations/v5` migration with the same
checksum as every earlier release, so ledgers written through go-migrations v4
stay valid; runners still on go-migrations v2 must first complete the
[ledger name upgrade](https://github.com/faustbrian/go-migrations/blob/v4.0.0/docs/operations.md#ledger-name-upgrade).

This library owns inbound request, RPC, queue-admission, and application
operation limits. It does not own authorization, billing quotas, WAF rules,
queue acknowledgement, outbound retries, or HTTP transport pacing. Outbound
request policy remains in http-client. Applications MAY compose a distributed
concurrency lease around a complete provider operation when the limit must span
all replicas; that lease is application admission, not HTTP retry or pacing.

## Memory quickstart

`PerSecond`, `PerMinute`, `PerHour` and `PerDay` build a fail-closed,
process-local token-bucket policy, and `SubjectKey` builds a hashed key. This
program admits five attempts and rejects the sixth. The bucket refills one unit
every period/n, so a rolling minute can admit up to about 2n; use `NewPolicy`
with `FixedWindow` or `SlidingWindow` for a hard cap per window. `ExamplePerMinute` in
[example_test.go](example_test.go) runs the same code.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	ratelimit "github.com/faustbrian/go-rate-limit/v4"
	"github.com/faustbrian/go-rate-limit/v4/memory"
)

func main() {
	policy, policyErr := ratelimit.PerMinute("login", 5)
	key, keyErr := ratelimit.SubjectKey("auth", "account", "account-123")
	if err := errors.Join(policyErr, keyErr); err != nil {
		log.Fatal(err)
	}
	backend, err := memory.New(memory.Options{MaxKeys: 100_000, Shards: 64})
	if err != nil {
		log.Fatal(err)
	}
	limiter, err := ratelimit.NewStrictService(backend)
	if err != nil {
		log.Fatal(err)
	}

	now := time.Now()
	for attempt := 1; attempt <= 6; attempt++ {
		decision, err := limiter.Admit(context.Background(), ratelimit.Request{
			Policy: policy, Key: key, Cost: 1, Now: now,
		})
		fmt.Println(attempt, decision.Allowed, err) // 6 false rate limit rejected
	}
}
```

Use `NewPolicy` and `NewKey` directly for burst, weighted costs, other
algorithms, strong consistency or fail-open behavior.

## HTTP quickstart

The middleware keys each request by client IP, sets the `RateLimit-*` headers
and answers `429 Too Many Requests` once the limit is spent. `ExampleNew` in
[adapters/http/example_test.go](adapters/http/example_test.go) runs the same
middleware with a fixed clock against recorded requests.

```go
package main

import (
	"fmt"
	"log"
	"net/http"

	ratelimit "github.com/faustbrian/go-rate-limit/v4"
	ratelimithttp "github.com/faustbrian/go-rate-limit/v4/adapters/http"
	"github.com/faustbrian/go-rate-limit/v4/memory"
)

func main() {
	policy, err := ratelimit.PerMinute("api", 2)
	if err != nil {
		log.Fatal(err)
	}
	backend, err := memory.New(memory.Options{MaxKeys: 100_000, Shards: 64})
	if err != nil {
		log.Fatal(err)
	}
	limiter, err := ratelimit.NewStrictService(backend)
	if err != nil {
		log.Fatal(err)
	}
	middleware, err := ratelimithttp.New(ratelimithttp.Options{Service: limiter, Policy: policy})
	if err != nil {
		log.Fatal(err)
	}
	handler, err := middleware.Wrap(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(writer, "hello")
	}))
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(http.ListenAndServe("127.0.0.1:8080", handler))
}
```

Behind a reverse proxy, set `ClientIP.TrustedProxies`; see
[docs/trusted-proxies.md](docs/trusted-proxies.md).

Memory is bounded and process-local. It must not be presented as a
cluster-wide limit.

## Five-minute Valkey quickstart

The Valkey backend is its own module, so install it beside the root:
`go get github.com/faustbrian/go-rate-limit/valkey/v4`.

    client, _ := valkeygo.NewClient(valkeygo.ClientOption{
        InitAddress: []string{"127.0.0.1:6379"},
    })
    defer client.Close()
    backend, _ := valkey.OpenStrict(ctx, client, valkey.Options{
        Prefix: "my-service-rate-limit",
        Timeout: 100 * time.Millisecond,
        Clock: valkey.ServerClock,
    })
    service, _ := ratelimit.NewStrictService(backend)

Valkey 9 or newer with maxmemory-policy=noeviction is required. Each state key
uses an opaque SHA-256 hash tag, all mutation is atomic Lua, scripts recover
from NOSCRIPT through valkey-go, and state has a bounded TTL.

## Packages

- Root: policy, request, decision, error, batch, service, and lease contracts.
- memory: bounded sharded process-local backend.
- valkey (`github.com/faustbrian/go-rate-limit/valkey/v4`, nested module):
  native valkey-go scripts and cluster-safe keys.
- postgres (`github.com/faustbrian/go-rate-limit/postgres/v4`, nested module):
  native pgx transactions, cleanup, and migrations ownership.

The root module requires neither pgx, valkey-go nor go-migrations; only an
application that imports a backend module pulls its driver.
- adapters/http and adapters/queue: strict inbound adapters; ratelimitrpc
  remains the supported JSON-RPC integration.
- adapters/authentication: strict authentication-compatible principal adapter.
- adapters/slog and adapters/otel: bounded slog and OpenTelemetry observations.
- ratelimittest: deterministic clocks, reference models, and conformance.

## Documentation

Start at [docs/README.md](docs/README.md). The API and adoption guides cover
algorithms, consistency, failure behavior, transports, migrations, operations,
security, performance, and troubleshooting.

See the versioned [Golib ecosystem index](https://github.com/faustbrian/go-library-tools/blob/v1.8.4/docs/ecosystem/README.md)
and [resilience package-family guidance](https://github.com/faustbrian/go-library-tools/blob/v1.8.4/docs/ecosystem/design-language.md#package-families-and-selection)
for the shared design language this module follows.

## Local verification

    go test ./...

With the qualified public verifier, `make check` and `make ci` select bounded
local checks; `make check-full` preserves explicit full assurance. The manifest
requires PostgreSQL and Valkey, so the service-aware Make route is distinct
from Go tests that skip live backends without their environment variables.

No core admission call sleeps or retries. See [CONTRIBUTING.md](CONTRIBUTING.md#verification)
for focused fuzzing, optional local mutation, disposable-service integration
and release boundaries.

## License

MIT. See [LICENSE](LICENSE).
