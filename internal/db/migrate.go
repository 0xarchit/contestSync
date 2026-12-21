package db

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"

	"github.com/0xarchit/contestsync/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Arbitrary but stable advisory lock key; all ContestSync instances contend on
// the same key so migrations never run concurrently.
const migrationAdvisoryLockID int64 = 10949208385547892

// Migrate applies every embedded SQL migration exactly once, tracked in
// schema_migrations. It runs on the write pool at startup so fresh
// deployments no longer require manual SQL.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		name TEXT PRIMARY KEY,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`); err != nil {
		return fmt.Errorf("creating schema_migrations table: %w", err)
	}

	entries, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		return fmt.Errorf("listing embedded migrations: %w", err)
	}
	sort.Strings(entries)

	for _, name := range entries {
		body, err := migrations.FS.ReadFile(name)
		if err != nil {
			return fmt.Errorf("reading migration %s: %w", name, err)
		}
		applied, err := applyMigration(ctx, pool, name, string(body))
		if err != nil {
			return err
		}
		if applied {
			slog.Info("applied database migration", "migration", name)
		}
	}
	return nil
}

func applyMigration(ctx context.Context, pool *pgxpool.Pool, name, body string) (bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationAdvisoryLockID); err != nil {
		return false, fmt.Errorf("acquiring migration lock: %w", err)
	}

	// Re-check under the lock: another instance may have applied it while we
	// were waiting.
	var exists bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE name = $1)", name).Scan(&exists); err != nil {
		return false, fmt.Errorf("checking migration %s: %w", name, err)
	}
	if exists {
		return false, nil
	}

	// Migration files contain multiple statements, which the extended query
	// protocol rejects; run them through the simple query protocol.
	if _, err := tx.Conn().PgConn().Exec(ctx, body).ReadAll(); err != nil {
		return false, fmt.Errorf("applying migration %s: %w", name, err)
	}

	if _, err := tx.Exec(ctx, "INSERT INTO schema_migrations (name) VALUES ($1)", name); err != nil {
		return false, fmt.Errorf("recording migration %s: %w", name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("committing migration %s: %w", name, err)
	}
	return true, nil
}
