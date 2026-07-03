package repository

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// CreateOutboxEventWithTx inserts an outbox event inside an existing pgx transaction.
// This is the primary method used by the outbox writer for atomicity.
func CreateOutboxEventWithTx(
	ctx context.Context,
	pgxTx pgx.Tx,
	aggregateID uuid.UUID,
	aggregateType, eventType string,
	payload any,
) error {
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal outbox payload: %w", err)
	}

	_, err = pgxTx.Exec(ctx, `
		INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, $2, $3, $4)
	`, aggregateType, aggregateID, eventType, payloadJSON)
	if err != nil {
		return fmt.Errorf("insert outbox event in tx: %w", err)
	}
	return nil
}
