package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// NewPool creates and validates a new pgxpool connection pool.
// The pool is returned ready to use; callers should defer pool.Close().
func NewPool(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return pool, nil
}

// HealthCheck returns nil if the pool can execute a simple query.
func HealthCheck(ctx context.Context, pool *pgxpool.Pool) error {
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres health check: %w", err)
	}
	return nil
}

// ReplicationSlotLag returns the WAL lag for a given replication slot name.
// Returns ("unknown", nil) if the slot does not exist.
func ReplicationSlotLag(ctx context.Context, pool *pgxpool.Pool, slotName string) (string, error) {
	var lag string
	err := pool.QueryRow(ctx, `
		SELECT coalesce(
			pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)),
			'unknown'
		) AS lag
		FROM pg_replication_slots
		WHERE slot_name = $1
	`, slotName).Scan(&lag)
	if err != nil {
		// Slot may not exist (e.g., before Debezium registers it).
		return "unknown", nil
	}
	return lag, nil
}
