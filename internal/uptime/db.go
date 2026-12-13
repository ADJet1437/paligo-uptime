package uptime

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var schema = []string{
	`CREATE TABLE IF NOT EXISTS targets (
	    url      text PRIMARY KEY,
	    next_due timestamptz NOT NULL,   -- the next slot that has not been scheduled yet
	    last_due timestamptz,            -- the slot of the last recorded result
	    failures int NOT NULL DEFAULT 0  -- consecutive failures
	)`,
	`CREATE INDEX IF NOT EXISTS targets_next_due ON targets (next_due)`,
}

// ConnectDB opens a Postgres pool, waiting for the database if it is still
// starting, and makes sure the table exists.
func ConnectDB(ctx context.Context, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(DatabaseURL)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	for {
		if err = pool.Ping(ctx); err == nil {
			break
		}
		Log("db", "waiting for Postgres: %v", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	// Processes starting together queue here instead of racing to create the table.
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(42)"); err != nil {
		return nil, err
	}
	for _, stmt := range schema {
		if _, err = tx.Exec(ctx, stmt); err != nil {
			return nil, err
		}
	}
	return pool, tx.Commit(ctx)
}
