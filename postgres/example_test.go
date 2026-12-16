package postgres_test

import (
	"fmt"

	ratelimitpostgres "github.com/faustbrian/go-rate-limit/postgres/v4"
)

// GoMigration returns the package-owned schema migration for a go-migrations
// v5 source; the application's runner applies it before serving traffic.
func ExampleGoMigration() {
	migration, err := ratelimitpostgres.GoMigration()
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(migration.Version(), migration.Name())
	// Output: 1 create_rate_limit_states
}
