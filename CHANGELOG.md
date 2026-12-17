# Changelog

All notable changes follow Keep a Changelog. The project uses semantic
versioning after v1.0.0.

## Unreleased

### Changed

- Run CI with this repository's own `scripts/check.sh` and standard tools
  pinned in `tools/go.mod`: `go vet`, race-enabled tests, glippy, govulncheck,
  gosec, gitleaks and apidiff, with PostgreSQL and Valkey as service
  containers. The repository no longer depends on go-library-tools;
  `.golib.yaml`, `modules.json`, `packages.json`, the Makefiles, the cspell
  setup, the API text baselines and the `.verification` evidence are removed.

## 4.0.0 - 2026-12-16

### Changed

- Move the module to `github.com/faustbrian/go-rate-limit/v4` and the
  PostgreSQL and Valkey backends into nested modules,
  `github.com/faustbrian/go-rate-limit/postgres/v4` and
  `github.com/faustbrian/go-rate-limit/valkey/v4`, released with `postgres/v`
  and `valkey/v` tags. The root module no longer requires pgx, valkey-go or
  go-migrations. Migration: replace `go-rate-limit/v3/postgres` with
  `go-rate-limit/postgres/v4`, `go-rate-limit/v3/valkey` with
  `go-rate-limit/valkey/v4`, and every other `go-rate-limit/v3` path with
  `go-rate-limit/v4`; see the [compatibility guide](docs/compatibility.md).
- Adopt `go-migrations/v5` in the PostgreSQL backend. `GoMigration` returns a
  v5 migration with the same version, name, transaction mode, SQL and
  checksum, so ledgers written by go-migrations v4 runners stay valid and need
  no alignment. Replace `github.com/faustbrian/go-migrations/v4` with `/v5`
  and build the go-migrations backend from a dedicated `*pgxpool.Pool`.
- The `adapters/otel` instrumentation scope follows the module major and is
  now `github.com/faustbrian/go-rate-limit/v4/adapters/otel`; update
  dashboards and views that select the v3 scope.

## 3.1.0 - 2026-12-15

### Added

- Add `PerSecond`, `PerMinute`, `PerHour` and `PerDay`, which build a
  fail-closed, process-local token-bucket policy from an ID and a limit, and
  `SubjectKey`, which builds a hashed version `v1` key from a namespace, kind
  and value.
- Show runnable memory and HTTP middleware quickstarts in the README, each
  backed by an `Example` test.

## 3.0.0 - 2026-10-23

### Changed

- Move the module to `github.com/faustbrian/go-rate-limit/v3` and adopt
  `go-migrations/v4`; `postgres.GoMigration` returns a v4 migration with the
  same checksum; complete the go-migrations
  [ledger name upgrade](https://github.com/faustbrian/go-migrations/blob/v4.0.0/docs/operations.md#ledger-name-upgrade) before the first v4
  run. The OpenTelemetry scope follows the module path:
  `github.com/faustbrian/go-rate-limit/v3/adapters/otel`.
- `adapters/otel` adds the `rate_limit.error.kind` attribute, and
  `adapters/slog` reports `outcome_unknown`, `canceled`, `unsupported` and
  `invalid` as distinct `error_kind` values that `ratelimitlog` logged as
  `internal`. A nil principal now fails with `ErrInvalidPolicy` rather than
  `ErrInvalidKey`.

### Removed

- Remove the deprecated `ratelimithttp`, `ratelimitlog`, `ratelimitprincipal`,
  `ratelimitqueue` and `ratelimittelemetry` packages. Import the matching
  `adapters/*` package. The HTTP and queue adapters require a
  `*ratelimit.StrictService` and return a `*Middleware` whose `Wrap` reports an
  error; `ratelimittelemetry.NewStrict` becomes `ratelimitotel.New`; move the
  `go-migrations` import to `/v4`. The removal precedes the announced support window;
  published v2 releases keep the packages and no further v2 releases are
  planned.

## 2.1.0 - 2026-10-22

### Changed

- Publish the current source and documentation with a fresh immutable tag.
- Build with Go 1.27.3 to address GO-2026-6809 in `crypto/x509`.
  Consumers should use Go 1.27.3 or newer.

- Retain PostgreSQL token state through its full burst refill horizon, including
  compatibility writers and backwards client clock observations, so cleanup
  cannot restore depleted capacity prematurely.

- Clarify source contracts for strict versus compatibility outcomes, borrowed
  collaborators, cancellation/cleanup budgets, lease expiry, memory eviction,
  proxy trust and deterministic key hashing without changing admission behavior.

- Align OpenTelemetry modules at v1.46.0, retaining metric aggregation
  fixes and the SDK endpoint-configuration disclosure fix
  (GHSA-8wmf-6v46-5gfg). Characterize lazy attribute filtering with
  caller-configured views while preserving observer scopes, metric names,
  and emitted attributes.
- Update the PostgreSQL driver to pgx v5.11.0. Pools remain caller-owned;
  review pgx's libpq-compatible connection-string changes when configuring
  them. Custom pgx.Rows implementations now require TypeMap, and text
  timestamptz scans use the client or configured scan location without
  changing the represented instant.

### Added

- Add opt-in memory `RejectOnCapacity` for bounded emergency admission that
  denies new keys instead of evicting consumed counters. Existing counters
  remain usable; callers explicitly own safe idle reclamation through `Sweep`.
  Default eviction behavior is unchanged.

- Add explicit strict atomic multi-bucket token admission with original-command
  replay. PostgreSQL migration 2 retains terminal success and rejection receipts;
  apply it after the existing schema migration before selecting this backend.
  Unknown outcomes require the same command and intent, never a new debit ID.
  Existing per-item batches, memory and Valkey backends remain unchanged.

### Security

- Run CI with Go 1.27.2, later raised to 1.27.3 in this release, to include
  standard-library security fixes while
  retaining Go 1.27.0 as the module minimum. Keep the reusable workflow and
  source-built tooling pinned to the same compiler-compatible revision.

## 2.0.0 - 2026-09-28

### Changed

- Publish the next major module at `github.com/faustbrian/go-rate-limit/v2`
  so PostgreSQL `GoMigration` can return the `go-migrations/v2` public type.
  Callers must update both module imports together; the package-owned SQL
  migration remains version 1 with the same name and statements.
  ([65f7b871f1](https://github.com/faustbrian/go-rate-limit/commit/65f7b871f166e4216b9a5ddd25b3028dced311d1))
- Change the OpenTelemetry instrumentation scopes from
  `github.com/faustbrian/go-rate-limit/adapters/otel` to
  `github.com/faustbrian/go-rate-limit/v2/adapters/otel` and from
  `github.com/faustbrian/go-rate-limit/ratelimittelemetry` to
  `github.com/faustbrian/go-rate-limit/v2/ratelimittelemetry`. Update dashboard
  and view selectors that match either former scope.
- Require Go 1.27.0 as the minimum supported and tested toolchain, replacing
  Go 1.26.6 in module and compatibility metadata.
  ([d38ad010ef](https://github.com/faustbrian/go-rate-limit/commit/d38ad010efaa125d2e2c965f48016cc27d691115))

## 1.1.0 - 2026-09-07

### Added

- Add strict admission, batch, lease, cancellation, deadline, and
  outcome-unknown contracts with strict memory, PostgreSQL, Valkey, and
  reference backends.
- Add checked HTTP and queue middleware plus successor authentication, slog,
  and OpenTelemetry adapters under `adapters/`.

### Deprecated

- Prefer `adapters/http`, `adapters/queue`, `adapters/slog`,
  `adapters/otel`, and `adapters/authentication` over `ratelimithttp`,
  `ratelimitqueue`, `ratelimitlog`, `ratelimittelemetry`, and
  `ratelimitprincipal`. The legacy package paths remain supported through the
  documented compatibility interval.

### Changed

- Direct new callers to strict constructors and successor adapter paths while
  preserving released v1 APIs and compatibility behavior.
- Saturate strict Valkey state TTLs for valid very-long policy
  periods instead of allowing duration overflow to collapse retention to one
  second.
- Make strict PostgreSQL state handling fail closed with `ErrCorrupt` for malformed
  sliding-window shape, out-of-range timestamps, remainders, token or lease
  costs, overflowing sliding usage, and state documents exceeding 128 KiB;
  oversized documents are rejected in SQL before their bytes cross the driver
  boundary.
- Reject strict transitions whose rollback-clamped effective time exceeds the
  exact backend range, and reject impossible same-revision fixed- or
  sliding-window usage or active sliding segment positions as corrupt state in
  PostgreSQL and Valkey. Same-period revisions retain full carried window
  consumption across capacity decreases and later increases; strict backends
  reject same-ID window-period changes instead of reinterpreting stored
  indexes. Valkey fixed windows derive their boundary from the clamped time.
- Preserve released reference and Valkey revision transitions by isolating
  strict revision and corruption validation from legacy mutation paths.
- Bound forwarded header bytes and hops while preserving the released
  `http.Header.Get` first-value behavior for repeated `X-Forwarded-For` lines.

- Replace copied repository tooling with the pinned `go-library-tools` v1.0.5
  contract while retaining package-owned policy and verification evidence.
- Replace copied repository tooling with the checksum-pinned
  `go-library-tools` v1.0.13 contract while retaining package-owned policy and
  verification evidence.
- Adopt the checksum-verified `go-library-tools` v1.4.0 CLI, schema-v2 cohesion
  metadata, repository-local cohesion gate, and immutable W14-enforcement
  workflow while retaining package-owned source and evidence.
- Reconcile the `go-migrations` dependency with the checksum published by the
  Go checksum database for its immutable v1.0.0 commit.

### Documentation

- Replace archived monorepo links and completed execution artifacts with a
  standalone, human-oriented documentation structure.
- Link the module to the immutable v1.4.0 Golib ecosystem index and resilience
  family guidance.

## 1.0.0 - 2026-08-25

### Changed

- Exclude intentional nested modules from root local-proxy archives so local,
  bootstrap, CI, and public module checksums describe the same source
  boundary.

- Track the pinned documentation-tool lockfile so clean CI checkouts install
  the exact validated cspell dependency.

- Reconcile standalone dependency checksums against deterministic current
  module archives so CI, local verification, and release consumers resolve
  identical content.

- Harden standalone documentation validation with deterministic spelling and
  link checks, package-specific documentation gates, and repository-local
  contributor guidance.

### Documentation

- Link the package README to package-owned documentation.

### Changed

- Publish the module from its standalone `github.com/faustbrian/go-rate-limit` identity while preserving its documented API and behavior.
- Refresh local `v0.0.0` owned-module checksums after dependency manifests and
  release notes were normalized; runtime behavior and public APIs are
  unchanged.
- Isolate live Valkey verification from interrupted mutation subprocesses by
  re-establishing the required `noeviction` policy before each process uses the
  disposable backend.
- Strengthen exact mutation boundaries across core validation, in-memory and
  distributed backends, and transport adapters without changing accepted
  inputs or admission semantics.
- Replace package-specific mutation floors and accepted timeouts with the
  canonical exact-100 repository runner.
- Require owned sibling modules at local `v0.0.0`; clean external consumers
  pin each module to an exact main pseudo-version.

- Clarify that applications may use distributed concurrency leases around
  complete outbound provider operations while `http-client` continues to own
  request pacing, retries, and transport policy.
- Use a deterministic execution budget for default fuzz smoke campaigns while
  retaining explicit duration overrides for extended fuzzing.
- Normalized standalone module metadata against the canonical owned dependency
  graph, including complete checksums for clean consumer resolution.
- Increase blocking benchmark samples from 100 to 10,000 operations so
  parallel harness setup is amortized before strict allocation checks.

### Added

- Immutable policies, bounded keys, typed decisions, stable errors, batch
  admission, observations, and guaranteed concurrency leases.
- Bounded memory, native Valkey 9, and native PostgreSQL implementations.
- HTTP, JSON-RPC, queue, principal, slog, and OpenTelemetry adapters.
- Reference models, cross-backend conformance, live fault tests, fuzzing,
  benchmarks, exact production coverage, documentation, and release workflows.

### Security

- Preserve live memory-backend leases under cardinality pressure instead of
  evicting them and reopening concurrency capacity.
- Bound policy IDs and revisions to telemetry-safe 64-byte identifiers so
  backend state and observations cannot carry arbitrary oversized labels.
- Reject arithmetic outside Valkey's exact integer range and bound each
  concurrency key to 1,024 live leases across every backend.
- Distinguish Valkey server-clock selection from Unix epoch timestamps and use
  fixed decimal encoding for large script values.
- Canonicalize PostgreSQL client time to the documented microsecond precision
  so reset metadata matches memory and Valkey exactly.
- Redact backend and driver details from public errors while preserving stable
  `errors.Is` classifications.
- Enforce hard bounds for observers, memory keys and shards, Valkey prefixes,
  trusted proxies, and PostgreSQL cleanup batches.
- Add blocking latency and allocation budgets for hot-key, cardinality, and
  batch benchmarks.
- Keep NilAway visible in local and hosted checks while treating findings as
  advisory rather than release-blocking.
- Prevent concurrency-capacity underflow during rolling policy reductions and
  reject oversized Valkey lease hashes before scanning their fields.
- Reject LeaseID retries whose weighted cost differs from the stored lease,
  while preserving exact old-revision retries during rolling deployments.
- Prevent fail-open policies from admitting on state corruption or arithmetic
  overflow; only availability and deadline failures may fail open.
