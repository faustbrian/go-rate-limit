# Contributing

## Before Editing

1. Read [`AGENTS.md`](AGENTS.md) and the affected package's docs.
2. Run `go test ./...` or the affected package's narrower tests.
3. Identify dependants among this repository's modules (`.`, `postgres`, `valkey`).
4. Preserve unrelated work and generated/corpus provenance.

## Changes

Keep commits focused and conventional. Update every affected changelog with
the behavior and migration impact. Public API changes require compatibility
evidence and documentation. Specification behavior requires a decision record,
fixture coverage, and interoperability evidence.

New direct dependencies and dependency updates must follow the
[dependency governance policy](AGENTS.md#dependencies-and-supply-chain). Package-local
update bots are forbidden; the root policy owns every module and action update.

Specification-backed changes must follow the
[specification governance contract](AGENTS.md#design), update
the affected stable decision entries, and complete the Specification Decisions
section of the pull request template. An unresolved interpretation or stale
source pin is release-blocking; peer behavior cannot silently select policy.

Mutation is optional local or scheduled assurance, not a required PR status.
Confirmed behavioral and security defects still require a focused regression
and repair; equivalent/invalid mutants retain reviewed narrow dispositions.

Do not add package-local workflows, permanent replacements, machine-specific
paths, bypass flags, broad mutation exclusions, or aggregate quality metrics
that hide a failing package.

## Verification

Ordinary `go test ./...` runs deterministic tests, fuzz seeds and saved corpus
regressions without sibling checkouts or ecosystem ledgers. Live PostgreSQL and
Valkey tests skip when their environment variables are absent; that is not live
backend qualification. Never point those tests at a shared or production service.

`scripts/check.sh` runs the same checks as CI: `go vet`, `go test -race`, the
glippy lint configured in `.glippy.toml`, govulncheck and gosec, for every
module. Tool versions are pinned in `tools/go.mod`, so the Go toolchain is the
only prerequisite. Run one step with `scripts/check.sh test` (or `vet`, `lint`,
`vuln`, `gosec`). `API_BASE=<commit> scripts/check.sh api` fails on
incompatible API changes since that commit; CI runs it against the pull
request's base. CI also runs `scripts/check-docs.sh` and a short fuzz smoke for
each registered fuzz target.

Select one target for short active fuzz exploration:

```bash
GOMAXPROCS=2 go test -run '^$' -fuzz '^FuzzNewKeyNeverLeaksHashedSubject$' -fuzztime=2s -parallel=1 -timeout=2m .
```

For backend changes, provision disposable Valkey 9 and PostgreSQL, then run
the live integration tests:

```bash
VALKEY_ADDRESS=127.0.0.1:6379 \
POSTGRES_URL='postgres://postgres:postgres@127.0.0.1:5432/rate_limit?sslmode=disable' \
scripts/check.sh test
```

glippy accepts the existing findings recorded in each module's
`.glippy-baseline.json`; new findings fail. Fix a finding, or suppress it
inline with `//glippy:ignore <rule> <reason>`. The `postgres` module's
`.glippy-contracts.toml` declares its nil-flow contracts. Secret scanning runs
gitleaks with `.gitleaks.toml`; reviewed false positives go in
`.gitleaksignore` as exact finding fingerprints.

## Adding A Module

Follow [repository structure policy](AGENTS.md#repository-structure). New modules
require an explicit purpose, ownership boundary, dependency review, package
catalog entry, full quality gates, documentation, changelog, license, security
policy and compatibility plan.
