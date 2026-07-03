// @title           Databridge API
// @version         1.0
// @description     Fintech Audit & Reconciliation Search API.
// @description
// @description     Provides immutable transaction audit trail, multi-condition Elasticsearch search,
// @description     and automatic reconciliation between PostgreSQL (source of truth) and Elasticsearch (search index).
// @description
// @description     **Pipeline**: POST /transactions → PostgreSQL + outbox → Debezium → Kafka → Indexer Worker → Elasticsearch
//
// @contact.name   Sang Tran
// @contact.url    https://github.com/sangtran-t/databridge
//
// @license.name  MIT
//
// @host      localhost:8080
// @BasePath  /
//
// @tag.name         transactions
// @tag.description  Create and retrieve financial transactions
//
// @tag.name         reconciliation
// @tag.description  Monitor sync state between PostgreSQL and Elasticsearch
//
// @tag.name         system
// @tag.description  Health checks and operational endpoints

package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	swaggerFiles "github.com/swaggo/files"
	ginSwagger "github.com/swaggo/gin-swagger"

	"github.com/sangtran-t/databridge/internal/config"
	_ "github.com/sangtran-t/databridge/internal/docs/swagger" // generated swagger docs
	esutil "github.com/sangtran-t/databridge/internal/elasticsearch"
	"github.com/sangtran-t/databridge/internal/handler"
	"github.com/sangtran-t/databridge/internal/outbox"
	pgutil "github.com/sangtran-t/databridge/internal/postgres"
	"github.com/sangtran-t/databridge/internal/postgres/migrations"
	"github.com/sangtran-t/databridge/internal/repository"
)

func main() {
	// Configure structured logging.
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	migrateOnly := flag.Bool("migrate-only", false, "run database migrations and exit")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		log.Fatal().Err(err).Msg("load config")
	}

	// Context for the whole application lifetime.
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Connect to Postgres.
	pool, err := pgutil.NewPool(ctx, cfg.DBDSN)
	if err != nil {
		log.Fatal().Err(err).Msg("connect to postgres")
	}
	defer pool.Close()
	log.Info().Msg("postgres connected")

	// Run migrations.
	if err := runMigrations(cfg.DBDSN); err != nil {
		log.Fatal().Err(err).Msg("run migrations")
	}
	log.Info().Msg("migrations complete")

	if *migrateOnly {
		log.Info().Msg("--migrate-only flag set, exiting")
		return
	}

	// Connect to Elasticsearch.
	esClient, err := esutil.NewClient(cfg.ESAddr)
	if err != nil {
		log.Fatal().Err(err).Msg("connect to elasticsearch")
	}
	log.Info().Msg("elasticsearch connected")

	// Wire up dependencies.
	txRepo := repository.NewTransactionRepository(pool)
	outboxWriter := outbox.NewWriter(pool)

	txHandler := handler.NewTransactionHandler(txRepo, outboxWriter)
	searchHandler := handler.NewSearchHandler(esClient)
	reconcileHandler := handler.NewReconciliationHandler(pool, esClient)
	healthHandler := handler.NewHealthHandler(pool, esClient)

	// Set up Gin router.
	router := gin.New()
	router.Use(gin.Recovery())
	router.Use(requestLogger())

	// Health endpoint (no API prefix).
	router.GET("/health", healthHandler.Health)

	// Swagger UI — available at /swagger/index.html
	router.GET("/swagger/*any", ginSwagger.WrapHandler(swaggerFiles.Handler))

	// API v1 routes.
	v1 := router.Group("/api/v1")
	{
		// Transactions — /search must come before /:id to avoid route conflicts.
		v1.GET("/transactions/search", searchHandler.Search)
		v1.POST("/transactions", txHandler.Create)
		v1.GET("/transactions/:id", txHandler.GetByID)

		// Reconciliation.
		v1.GET("/reconciliation/status", reconcileHandler.Status)
		v1.GET("/reconciliation/diffs", reconcileHandler.Diffs)
	}

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%s", cfg.HTTPPort),
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Start HTTP server in a goroutine.
	go func() {
		log.Info().
			Str("addr", srv.Addr).
			Str("swagger", fmt.Sprintf("http://localhost:%s/swagger/index.html", cfg.HTTPPort)).
			Msg("API server starting")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("HTTP server error")
		}
	}()

	// Block until signal received.
	<-ctx.Done()
	log.Info().Msg("shutdown signal received")

	// Graceful shutdown with 30s timeout.
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error().Err(err).Msg("HTTP server shutdown error")
	}
	log.Info().Msg("API server stopped")
}

// runMigrations runs all pending database migrations using golang-migrate.
func runMigrations(dsn string) error {
	// Use iofs to read embedded SQL migration files from the migrations package.
	srcDriver, err := iofs.New(migrations.FS, ".")
	if err != nil {
		return fmt.Errorf("create iofs migration source: %w", err)
	}

	m, err := migrate.NewWithSourceInstance("iofs", srcDriver, dsn)
	if err != nil {
		return fmt.Errorf("create migrator: %w", err)
	}
	defer m.Close()

	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("migrate up: %w", err)
	}
	return nil
}

// requestLogger returns a Gin middleware that logs each request with zerolog.
func requestLogger() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		log.Info().
			Str("method", c.Request.Method).
			Str("path", c.Request.URL.Path).
			Int("status", c.Writer.Status()).
			Dur("latency", time.Since(start)).
			Str("ip", c.ClientIP()).
			Msg("request")
	}
}
