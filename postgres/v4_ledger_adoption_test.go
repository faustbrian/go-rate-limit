package postgres_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	migrations "github.com/faustbrian/go-migrations/v5"
	migrationspostgres "github.com/faustbrian/go-migrations/v5/postgres"
	ratelimitpostgres "github.com/faustbrian/go-rate-limit/postgres/v4"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// v4LedgerDDL is the public.migrations table that go-migrations v4.0.1
// creates before it records history.
const v4LedgerDDL = `CREATE TABLE IF NOT EXISTS public.migrations (
    version bigint PRIMARY KEY CHECK (version > 0),
    kind text NOT NULL CHECK (kind IN ('migration', 'baseline')),
    name text NOT NULL CHECK (name <> ''),
    checksum text NOT NULL CHECK (checksum ~ '^sha256:[0-9a-f]{64}$'),
    started_at timestamptz NOT NULL,
    finished_at timestamptz NULL,
    execution_time_ms bigint NOT NULL DEFAULT 0 CHECK (execution_time_ms >= 0),
    dirty boolean NOT NULL,
    engine text NOT NULL,
    engine_version text NOT NULL,
    CHECK ((dirty AND finished_at IS NULL) OR (NOT dirty AND finished_at IS NOT NULL))
)`

// v4LedgerRows are the rows a go-migrations v4.0.1 runner recorded when it
// applied the published go-rate-limit v3.1.0 migrations to an empty database.
var v4LedgerRows = []struct {
	version  int64
	name     string
	checksum string
}{
	{version: 1, name: "create_rate_limit_states", checksum: "sha256:226a909b16bd2b3d39f58901f4306a3186e5b125340dd72cc7cad70e4160fbd1"},
}

type adoptionSource []migrations.Migration

func (source adoptionSource) Load(context.Context) ([]migrations.Migration, error) {
	return source, nil
}

// A database that a go-migrations v4 runner migrated must look fully applied
// to the go-migrations v5 backend: nothing pending, nothing applied and the
// recorded history untouched.
func TestGoMigrationsV5AdoptsV4Ledger(t *testing.T) {
	url := os.Getenv("POSTGRES_URL")
	if url == "" {
		t.Skip("POSTGRES_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool := openAdoptionDatabase(ctx, t, url)

	{
		migration := ratelimitpostgres.SchemaMigration()
		if _, err := pool.Exec(ctx, migration.Up); err != nil {
			t.Fatalf("apply schema migration 1: %v", err)
		}
	}
	if _, err := pool.Exec(ctx, v4LedgerDDL); err != nil {
		t.Fatalf("create v4 ledger: %v", err)
	}
	started := time.Date(2026, 12, 16, 2, 26, 8, 966238000, time.UTC)
	for _, row := range v4LedgerRows {
		if _, err := pool.Exec(ctx, `INSERT INTO public.migrations
			(version, kind, name, checksum, started_at, finished_at, execution_time_ms, dirty, engine, engine_version)
			VALUES ($1, 'migration', $2, $3, $4, $5, 5, false, 'postgres', 'v1')`,
			row.version, row.name, row.checksum, started, started.Add(5500*time.Microsecond)); err != nil {
			t.Fatalf("seed v4 ledger row %d: %v", row.version, err)
		}
	}
	before := readLedger(ctx, t, pool)

	var source adoptionSource
	{
		migration, err := ratelimitpostgres.GoMigration()
		if err != nil {
			t.Fatalf("go migration 1: %v", err)
		}
		source = append(source, migration)
	}
	backend, err := migrationspostgres.New(pool)
	if err != nil {
		t.Fatalf("migrationspostgres.New() error = %v", err)
	}
	runner, err := migrations.NewRunner(source, backend)
	if err != nil {
		t.Fatalf("migrations.NewRunner() error = %v", err)
	}
	plan, err := runner.Plan(ctx)
	if err != nil {
		t.Fatalf("Plan() error = %v", err)
	}
	if steps := plan.Steps(); len(steps) != 0 {
		t.Fatalf("Plan() has %d pending steps, want none", len(steps))
	}
	status, err := runner.Status(ctx)
	if err != nil {
		t.Fatalf("Status() error = %v", err)
	}
	entries := status.Entries()
	if len(entries) != len(v4LedgerRows) {
		t.Fatalf("Status() has %d entries, want %d", len(entries), len(v4LedgerRows))
	}
	for _, entry := range entries {
		if entry.State() != migrations.StateApplied {
			t.Errorf("Status() version %d state = %v, want applied", entry.Version(), entry.State())
		}
	}
	result, err := runner.Up(ctx)
	if err != nil {
		t.Fatalf("Up() error = %v", err)
	}
	if records := result.Records(); len(records) != 0 {
		t.Fatalf("Up() applied %d migrations, want none", len(records))
	}
	if after := readLedger(ctx, t, pool); after != before {
		t.Fatalf("ledger changed:\nbefore %s\nafter  %s", before, after)
	}
	if acquired := pool.Stat().AcquiredConns(); acquired != 0 {
		t.Fatalf("%d pool connections still leased after the runner finished", acquired)
	}
}

func readLedger(ctx context.Context, t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var ledger string
	if err := pool.QueryRow(ctx, `SELECT string_agg(row(version, kind, name, checksum, started_at,
		finished_at, execution_time_ms, dirty, engine, engine_version)::text, ';' ORDER BY version)
		FROM public.migrations`).Scan(&ledger); err != nil {
		t.Fatalf("read ledger: %v", err)
	}
	return ledger
}

// openAdoptionDatabase returns a pool on a new empty database, because the
// go-migrations ledger is always public.migrations.
func openAdoptionDatabase(ctx context.Context, t *testing.T, url string) *pgxpool.Pool {
	t.Helper()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("open admin pool: %v", err)
	}
	t.Cleanup(admin.Close)
	suffix := make([]byte, 8)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	name := "v4_ledger_" + hex.EncodeToString(suffix)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanup, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Errorf("drop database: %v", err)
		}
	})
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse pool config: %v", err)
	}
	config.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// A fresh database gets migration 1 from the go-migrations v5 backend, and the
// runner returns every pool connection it leased.
func TestGoMigrationsV5InstallsFreshDatabase(t *testing.T) {
	url := os.Getenv("POSTGRES_URL")
	if url == "" {
		t.Skip("POSTGRES_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool := openAdoptionDatabase(ctx, t, url)

	migration, err := ratelimitpostgres.GoMigration()
	if err != nil {
		t.Fatalf("GoMigration() error = %v", err)
	}
	backend, err := migrationspostgres.New(pool)
	if err != nil {
		t.Fatalf("migrationspostgres.New() error = %v", err)
	}
	runner, err := migrations.NewRunner(adoptionSource{migration}, backend)
	if err != nil {
		t.Fatalf("migrations.NewRunner() error = %v", err)
	}
	result, err := runner.Up(ctx)
	if err != nil {
		t.Fatalf("Up() error = %v", err)
	}
	records := result.Records()
	if len(records) != 1 {
		t.Fatalf("Up() applied %d migrations, want 1", len(records))
	}
	var (
		name, checksum, kind string
		dirty, finished      bool
	)
	if err := pool.QueryRow(ctx, `SELECT name, checksum, kind, dirty, finished_at IS NOT NULL
		FROM public.migrations WHERE version = 1`).Scan(&name, &checksum, &kind, &dirty, &finished); err != nil {
		t.Fatalf("read ledger row: %v", err)
	}
	want := v4LedgerRows[0]
	if name != want.name || checksum != want.checksum || kind != "migration" || dirty || !finished {
		t.Fatalf("ledger row = %s/%s/%s dirty=%t finished=%t, want %s/%s/migration clean and finished",
			name, checksum, kind, dirty, finished, want.name, want.checksum)
	}
	var table, index string
	if err := pool.QueryRow(ctx, `SELECT to_regclass('rate_limit_states')::text,
		to_regclass('rate_limit_states_expires_at_idx')::text`).Scan(&table, &index); err != nil {
		t.Fatalf("look up schema objects: %v", err)
	}
	if table != "rate_limit_states" || index != "rate_limit_states_expires_at_idx" {
		t.Fatalf("schema objects = %q, %q, want the table and its expires_at index", table, index)
	}
	if acquired := pool.Stat().AcquiredConns(); acquired != 0 {
		t.Fatalf("%d pool connections still leased after Up", acquired)
	}
}
