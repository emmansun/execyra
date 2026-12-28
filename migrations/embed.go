// Package migrations embeds the versioned SQL migrations and exposes the goose
// runner used by execyra-api and the test fixtures (design D15/D16).
package migrations

import (
	"context"
	"embed"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

// Up migration files, embedded so the API binary needs no migration files on disk.
//
//go:embed *.sql
var UpFiles embed.FS

// Up applies every pending migration in order. It is idempotent: running it
// against an already-migrated schema is a no-op.
func Up(ctx context.Context, pool *pgxpool.Pool) ([]*goose.MigrationResult, error) {
	return UpFS(ctx, pool, UpFiles)
}

// UpFS applies migrations from an arbitrary filesystem (used by tests).
func UpFS(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) ([]*goose.MigrationResult, error) {
	// OpenDBFromPool borrows connections from the pool and does not close the
	// pool when the returned *sql.DB is closed.
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()

	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		db,
		fsys,
		goose.WithLogger(goose.NopLogger()),
	)
	if err != nil {
		return nil, fmt.Errorf("create goose provider: %w", err)
	}
	results, err := provider.Up(ctx)
	if err != nil {
		return nil, fmt.Errorf("apply migrations: %w", err)
	}
	return results, nil
}
