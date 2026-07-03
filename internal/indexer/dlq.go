package indexer

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DLQWriter writes failed Kafka events to the indexer_dlq Postgres table
// for later inspection and manual/automated retry.
type DLQWriter struct {
	pool *pgxpool.Pool
}

// NewDLQWriter creates a new DLQWriter backed by the given connection pool.
func NewDLQWriter(pool *pgxpool.Pool) *DLQWriter {
	return &DLQWriter{pool: pool}
}

// Write inserts a failed event into the indexer_dlq table.
// The payload is stored as JSONB for easy querying.
func (w *DLQWriter) Write(
	ctx context.Context,
	topic string,
	offset int64,
	rawPayload []byte,
	errMsg string,
) error {
	// Attempt to parse payload as JSON for JSONB storage.
	// If it's not valid JSON, wrap it in a JSON object.
	var payloadJSON json.RawMessage
	if json.Valid(rawPayload) {
		payloadJSON = json.RawMessage(rawPayload)
	} else {
		wrapped, _ := json.Marshal(map[string]string{"raw": string(rawPayload)})
		payloadJSON = json.RawMessage(wrapped)
	}

	id := uuid.New()
	_, err := w.pool.Exec(ctx, `
		INSERT INTO indexer_dlq (id, kafka_topic, kafka_offset, payload, error_message)
		VALUES ($1, $2, $3, $4, $5)
	`, id, topic, offset, payloadJSON, errMsg)
	if err != nil {
		return fmt.Errorf("insert dlq entry (topic=%s offset=%d): %w", topic, offset, err)
	}
	return nil
}
