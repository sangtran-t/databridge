package outbox

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sangtran-t/databridge/internal/domain"
	"github.com/sangtran-t/databridge/internal/repository"
)

// Writer atomically writes a transaction and its outbox event within a single
// Postgres transaction, implementing the Transactional Outbox pattern.
//
// This ensures that either both the transaction record and the outbox event
// are committed, or neither is — preventing dual-write race conditions.
type Writer struct {
	pool *pgxpool.Pool
}

// NewWriter creates a new outbox Writer backed by the given connection pool.
func NewWriter(pool *pgxpool.Pool) *Writer {
	return &Writer{pool: pool}
}

// WriteTransaction inserts a domain.Transaction and its corresponding outbox
// event in a single atomic Postgres transaction.
func (w *Writer) WriteTransaction(ctx context.Context, tx *domain.Transaction) error {
	pgxTx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		// Rollback is a no-op if the transaction was already committed.
		_ = pgxTx.Rollback(ctx)
	}()

	// Step 1: Insert the transaction record.
	if err := repository.CreateWithTx(ctx, pgxTx, tx); err != nil {
		return fmt.Errorf("create transaction: %w", err)
	}

	// Step 2: Insert the outbox event with a full snapshot of the transaction.
	// The payload MUST be a full snapshot (not a diff) for idempotent ES indexing.
	if err := repository.CreateOutboxEventWithTx(
		ctx, pgxTx,
		tx.ID,
		"transaction",
		"TransactionCreated",
		tx,
	); err != nil {
		return fmt.Errorf("create outbox event: %w", err)
	}

	// Step 3: Commit — both records are visible atomically.
	if err := pgxTx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}
