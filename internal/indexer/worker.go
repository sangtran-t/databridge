package indexer

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"
	"github.com/twmb/franz-go/pkg/kgo"

	esindex "github.com/sangtran-t/databridge/internal/elasticsearch"
	"github.com/sangtran-t/databridge/internal/kafka"
)

const (
	maxRetries = 3
	retryDelay = 500 * time.Millisecond
)

// Worker consumes Kafka records from the Debezium outbox topic and upserts
// each event into Elasticsearch. Failed events after maxRetries are written
// to the dead-letter queue (DLQ) in Postgres.
type Worker struct {
	consumer *kafka.Consumer
	esClient *elasticsearch.Client
	dlq      *DLQWriter
	topic    string
}

// NewWorker creates a new indexer Worker.
func NewWorker(consumer *kafka.Consumer, esClient *elasticsearch.Client, pool *pgxpool.Pool, topic string) *Worker {
	return &Worker{
		consumer: consumer,
		esClient: esClient,
		dlq:      NewDLQWriter(pool),
		topic:    topic,
	}
}

// Run starts the indexer loop. It blocks until the context is cancelled.
// On cancellation, it commits any pending offsets and returns gracefully.
func (w *Worker) Run(ctx context.Context) error {
	log.Info().Str("topic", w.topic).Msg("indexer worker starting")

	for {
		fetches := w.consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			// Context cancelled during poll — exit cleanly.
			log.Info().Msg("indexer worker stopping — context cancelled")
			w.consumer.Close()
			return nil
		}

		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				log.Error().
					Err(fe.Err).
					Str("topic", fe.Topic).
					Int32("partition", fe.Partition).
					Msg("kafka fetch error")
			}
			// Non-fatal: continue polling.
			continue
		}

		var toCommit []*kgo.Record

		fetches.EachRecord(func(record *kgo.Record) {
			if err := w.processRecord(ctx, record); err != nil {
				// processRecord already wrote to DLQ on unrecoverable failure.
				log.Error().
					Err(err).
					Int64("offset", record.Offset).
					Msg("indexer: record processing failed, written to DLQ")
			}
			// Always add to commit list — DLQ events should not block the pipeline.
			toCommit = append(toCommit, record)
		})

		if len(toCommit) > 0 {
			if err := w.consumer.CommitRecords(ctx, toCommit...); err != nil {
				log.Error().Err(err).Msg("indexer: failed to commit kafka offsets")
				// Do not return — we'll retry on next poll.
			}
		}
	}
}

// processRecord unmarshals a single Kafka record and upserts it into Elasticsearch.
// It retries up to maxRetries times before writing the record to the DLQ.
func (w *Worker) processRecord(ctx context.Context, record *kgo.Record) error {
	var event kafka.TransactionEvent
	payloadBytes := record.Value

	// Handle cases where the event payload is wrapped inside a JSON string.
	// This can happen if the Debezium outbox router does not expand the JSONB column natively.
	if len(payloadBytes) > 0 && payloadBytes[0] == '"' {
		var unescapedStr string
		if err := json.Unmarshal(payloadBytes, &unescapedStr); err == nil {
			payloadBytes = []byte(unescapedStr)
		}
	}

	if err := json.Unmarshal(payloadBytes, &event); err != nil {
		// Malformed payload — cannot retry; send immediately to DLQ.
		dlqErr := fmt.Sprintf("unmarshal transaction event: %v", err)
		_ = w.dlq.Write(ctx, record.Topic, record.Offset, record.Value, dlqErr)
		return fmt.Errorf("unmarshal record offset=%d: %w", record.Offset, err)
	}

	// Validate required fields.
	if event.ID == "" {
		dlqErr := "transaction event missing id"
		_ = w.dlq.Write(ctx, record.Topic, record.Offset, record.Value, dlqErr)
		return fmt.Errorf("missing id in record offset=%d", record.Offset)
	}

	doc := event.ToESDocument()

	// Retry loop — ES may be temporarily unavailable.
	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		if err := esindex.IndexDocument(ctx, w.esClient, doc); err != nil {
			lastErr = err
			log.Warn().
				Err(err).
				Str("tx_id", event.ID).
				Int("attempt", attempt).
				Msg("indexer: es upsert failed, retrying")

			if attempt < maxRetries {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(retryDelay * time.Duration(attempt)):
				}
			}
			continue
		}

		// Success.
		log.Info().
			Str("tx_id", event.ID).
			Int("attempt", attempt).
			Msg("indexer: transaction indexed")
		return nil
	}

	// All retries exhausted — write to DLQ.
	dlqErr := fmt.Sprintf("es upsert failed after %d attempts: %v", maxRetries, lastErr)
	if writeErr := w.dlq.Write(ctx, record.Topic, record.Offset, record.Value, dlqErr); writeErr != nil {
		log.Error().Err(writeErr).Msg("indexer: failed to write to DLQ")
	}
	return fmt.Errorf("es upsert failed for tx_id=%s: %w", event.ID, lastErr)
}
