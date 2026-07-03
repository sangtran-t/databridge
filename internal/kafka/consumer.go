package kafka

import (
	"context"
	"fmt"

	"github.com/rs/zerolog/log"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Consumer wraps a franz-go kafka client for consuming messages.
type Consumer struct {
	client *kgo.Client
	topic  string
}

// NewConsumer creates a new franz-go Kafka consumer.
// It joins the specified consumer group and subscribes to the given topic.
func NewConsumer(brokers []string, groupID, topic string) (*Consumer, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topic),
		// Commit offsets manually for at-least-once semantics.
		kgo.DisableAutoCommit(),
		// Start from the beginning if no committed offset exists.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}

	// Verify connectivity.
	if err := client.Ping(context.Background()); err != nil {
		client.Close()
		return nil, fmt.Errorf("ping kafka brokers: %w", err)
	}

	return &Consumer{
		client: client,
		topic:  topic,
	}, nil
}

// PollFetches blocks until records are available or the context is cancelled.
// Returns the fetched records for processing.
func (c *Consumer) PollFetches(ctx context.Context) kgo.Fetches {
	return c.client.PollFetches(ctx)
}

// CommitRecords commits the offsets of the given records back to Kafka.
// This MUST be called after successfully processing (or DLQ-ing) each record
// to avoid reprocessing on restart.
func (c *Consumer) CommitRecords(ctx context.Context, records ...*kgo.Record) error {
	if err := c.client.CommitRecords(ctx, records...); err != nil {
		return fmt.Errorf("commit kafka records: %w", err)
	}
	return nil
}

// Close gracefully shuts down the consumer, committing any pending offsets.
func (c *Consumer) Close() {
	log.Info().Msg("closing kafka consumer")
	c.client.Close()
}
