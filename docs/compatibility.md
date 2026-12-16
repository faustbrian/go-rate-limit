# Compatibility and residuals

[Documentation index](README.md)

Version 3 removed the legacy `ratelimithttp`, `ratelimitlog`,
`ratelimitprincipal`, `ratelimitqueue` and `ratelimittelemetry` packages
before their announced support window ended. Published v2 releases keep them;
no further v2 releases are planned. The root `NewService` and direct backend methods remain
beside the strict APIs.

The remaining known residuals are:

1. The root-v1 pgx and OpenTelemetry dependency bundles remain intentional in
   v1. From v4 the root module carries only OpenTelemetry; pgx, valkey-go and
   go-migrations live in the nested backend modules.
2. Generic `go-retry/retryadapter` remains a supported path.
3. `ratelimitrpc` naming and semantic redesign are deferred.
4. Released `go-retry/retryhttp` permissive validation and cause formatting
   remain outside this module and unchanged.
5. Public searches cannot prove that no external consumers exist.
6. Phase 4 resilience-stack composition ordering is deferred.
7. Legacy root-service typed-nil, cancellation, batch continuation and
   cancellation-text behavior remains supported and characterized.
8. Direct legacy backend methods do not classify post-dispatch unknown
   outcomes under the strict contract.
9. `ratelimittest.Reference` implements strict parity in this release; no
   reference-parity work is deferred.
10. Legacy `go-retry.Do` known-terminal/classifier-panic cause formatting,
    potentially unbounded disclosure, and direct/joined traversal remain
    beside the bounded `DoStrict` behavior and are not changed here.

Version 4 moves the PostgreSQL and Valkey backends into nested modules, so
the root module no longer requires pgx, valkey-go or go-migrations. Moving
from v3 changes these import paths:

| v3 | v4 |
| --- | --- |
| `github.com/faustbrian/go-rate-limit/v3` | `github.com/faustbrian/go-rate-limit/v4` |
| `github.com/faustbrian/go-rate-limit/v3/postgres` | `github.com/faustbrian/go-rate-limit/postgres/v4` |
| `github.com/faustbrian/go-rate-limit/v3/valkey` | `github.com/faustbrian/go-rate-limit/valkey/v4` |
| `github.com/faustbrian/go-rate-limit/v3/<other>` | `github.com/faustbrian/go-rate-limit/v4/<other>` |

Each backend is released with its own `postgres/v4.x.y` or `valkey/v4.x.y`
tag; add the backend module beside the root with `go get`. The PostgreSQL
backend's `GoMigration` now returns a `go-migrations/v5.Migration` with the
same checksum v2 and v3 recorded, so replace `go-migrations/v4` with `/v5`
together; go-migrations v5 runs PostgreSQL through a caller-owned
`*pgxpool.Pool` and reads ledgers that v4 runners wrote without any
alignment. The `adapters/otel` instrumentation scope follows the module major
and becomes `github.com/faustbrian/go-rate-limit/v4/adapters/otel`; update
dashboards and views that select the v3 scope. Package names and every other
API stay the same.

The v3 module returned a `go-migrations/v4.Migration` from
`postgres.GoMigration` with the checksum v2 recorded. Callers must update
rate-limit and migrations import paths together and complete the
[ledger name upgrade](https://github.com/faustbrian/go-migrations/blob/v4.0.0/docs/operations.md#ledger-name-upgrade) before the first go-migrations v4
run. v3 had no `adapters/jsonrpc` package, nested module, or independent
successor tag; v4 adds the nested backend modules described above.

Continue with [Concepts and API](api.md).
