package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"golang.org/x/sync/errgroup"

	"github.com/sangtran-t/databridge/internal/config"
	esutil "github.com/sangtran-t/databridge/internal/elasticsearch"
	"github.com/sangtran-t/databridge/internal/indexer"
	kafkaclient "github.com/sangtran-t/databridge/internal/kafka"
	pgutil "github.com/sangtran-t/databridge/internal/postgres"
	"github.com/sangtran-t/databridge/internal/reconciler"
)

func main() {
	// Configure structured logging.
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	cfg, err := config.LoadWorker()
	if err != nil {
		log.Fatal().Err(err).Msg("load worker config")
	}

	// Context cancelled on SIGINT/SIGTERM.
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Connect to Postgres.
	pool, err := pgutil.NewPool(ctx, cfg.DBDSN)
	if err != nil {
		log.Fatal().Err(err).Msg("connect to postgres")
	}
	defer pool.Close()
	log.Info().Msg("postgres connected")

	// Connect to Elasticsearch.
	esClient, err := esutil.NewClient(cfg.ESAddr)
	if err != nil {
		log.Fatal().Err(err).Msg("connect to elasticsearch")
	}
	log.Info().Msg("elasticsearch connected")

	// Create Kafka consumer.
	consumer, err := kafkaclient.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID, cfg.KafkaTopic)
	if err != nil {
		log.Fatal().Err(err).Msg("create kafka consumer")
	}

	// Create workers.
	indexerWorker := indexer.NewWorker(consumer, esClient, pool, cfg.KafkaTopic)
	reconcilerWorker := reconciler.NewWorker(pool, esClient)

	// Run both workers concurrently.
	// If either returns a non-nil error, the errgroup cancels the context.
	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return indexerWorker.Run(gCtx)
	})

	g.Go(func() error {
		reconcilerWorker.Run(gCtx)
		return nil
	})

	if err := g.Wait(); err != nil {
		log.Error().Err(err).Msg("worker exited with error")
	}
	log.Info().Msg("worker process stopped")
}
