package repository

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sangtran-t/databridge/internal/domain"
	"github.com/shopspring/decimal"
)

// TransactionRepository defines the interface for transaction persistence.
type TransactionRepository interface {
	GetByID(ctx context.Context, id uuid.UUID) (*domain.Transaction, error)
	Count(ctx context.Context) (int64, error)
	// ListIDs returns transaction IDs ordered by created_at DESC for reconciliation.
	ListIDs(ctx context.Context, limit int) ([]string, error)
}

type pgTransactionRepository struct {
	pool *pgxpool.Pool
}

// NewTransactionRepository creates a new Postgres-backed TransactionRepository.
func NewTransactionRepository(pool *pgxpool.Pool) TransactionRepository {
	return &pgTransactionRepository{pool: pool}
}

// GetByID fetches a single transaction by its UUID primary key.
func (r *pgTransactionRepository) GetByID(ctx context.Context, id uuid.UUID) (*domain.Transaction, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT id, reference_code, sender_id, receiver_id,
		       amount, currency, tx_type, status,
		       metadata, created_at, updated_at
		FROM transactions
		WHERE id = $1
	`, id)

	return scanTransaction(row)
}

// Count returns the total number of transactions in the table.
func (r *pgTransactionRepository) Count(ctx context.Context) (int64, error) {
	var count int64
	err := r.pool.QueryRow(ctx, `SELECT COUNT(*) FROM transactions`).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count transactions: %w", err)
	}
	return count, nil
}

// ListIDs returns up to `limit` transaction IDs ordered by created_at DESC.
func (r *pgTransactionRepository) ListIDs(ctx context.Context, limit int) ([]string, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id FROM transactions ORDER BY created_at DESC LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("list transaction ids: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan transaction id: %w", err)
		}
		ids = append(ids, id.String())
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate transaction ids: %w", err)
	}

	return ids, nil
}

// scanTransaction scans a single row into a domain.Transaction.
func scanTransaction(row pgx.Row) (*domain.Transaction, error) {
	var t domain.Transaction
	var amountStr string
	var txTypeStr string
	var statusStr string
	var metadataJSON []byte

	err := row.Scan(
		&t.ID, &t.ReferenceCode, &t.SenderID, &t.ReceiverID,
		&amountStr, &t.Currency, &txTypeStr, &statusStr,
		&metadataJSON, &t.CreatedAt, &t.UpdatedAt,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("scan transaction: %w", err)
	}

	t.Amount, err = decimal.NewFromString(amountStr)
	if err != nil {
		return nil, fmt.Errorf("parse amount %q: %w", amountStr, err)
	}

	t.TxType = domain.TxType(txTypeStr)
	t.Status = domain.TxStatus(statusStr)

	if err := json.Unmarshal(metadataJSON, &t.Metadata); err != nil {
		return nil, fmt.Errorf("unmarshal metadata: %w", err)
	}

	return &t, nil
}

// CreateWithTx inserts a transaction using an existing pgx transaction.
// This is used by the outbox writer to ensure atomicity.
func CreateWithTx(ctx context.Context, pgxTx pgx.Tx, tx *domain.Transaction) error {
	metadataJSON, err := json.Marshal(tx.Metadata)
	if err != nil {
		return fmt.Errorf("marshal metadata: %w", err)
	}

	_, err = pgxTx.Exec(ctx, `
		INSERT INTO transactions (
			id, reference_code, sender_id, receiver_id,
			amount, currency, tx_type, status,
			metadata, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`,
		tx.ID, tx.ReferenceCode, tx.SenderID, tx.ReceiverID,
		tx.Amount.String(), tx.Currency, string(tx.TxType), string(tx.Status),
		metadataJSON, tx.CreatedAt, tx.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert transaction in tx: %w", err)
	}
	return nil
}
