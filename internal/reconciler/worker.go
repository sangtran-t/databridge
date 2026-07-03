package reconciler

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"

	esindex "github.com/sangtran-t/databridge/internal/elasticsearch"
	"github.com/sangtran-t/databridge/internal/domain"
	"github.com/sangtran-t/databridge/internal/repository"
)

const (
	// reconcileInterval is how often the reconciler checks for drift.
	reconcileInterval = 5 * time.Minute
	// sampleSize is the number of most-recent transaction IDs to compare.
	sampleSize = 1000
)

// Worker periodically reconciles the transaction count between Postgres
// (source of truth) and Elasticsearch (search index).
//
// Logic:
//  1. Count check: fast COUNT(*) vs ES _count
//  2. If counts differ: sample the most recent 1000 IDs and check which are
//     missing from ES (or spuriously present in ES but not Postgres).
//  3. Write results to reconciliation_runs table.
type Worker struct {
	pool     *pgxpool.Pool
	esClient *elasticsearch.Client
	txRepo   repository.TransactionRepository
}

// NewWorker creates a new reconciler Worker.
func NewWorker(pool *pgxpool.Pool, esClient *elasticsearch.Client) *Worker {
	txRepo := repository.NewTransactionRepository(pool)
	return &Worker{
		pool:     pool,
		esClient: esClient,
		txRepo:   txRepo,
	}
}

// Run starts the reconciliation loop. It performs an immediate check on start,
// then repeats every reconcileInterval. Blocks until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	log.Info().Dur("interval", reconcileInterval).Msg("reconciler worker starting")

	// Run immediately on startup.
	w.reconcile(ctx)

	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Info().Msg("reconciler worker stopping")
			return
		case <-ticker.C:
			w.reconcile(ctx)
		}
	}
}

// RunOnce executes a single reconciliation cycle and returns the run ID.
// Used for API-triggered reconciliation.
func (w *Worker) RunOnce(ctx context.Context) (uuid.UUID, error) {
	return w.reconcile(ctx)
}

// reconcile executes one full reconciliation cycle.
func (w *Worker) reconcile(ctx context.Context) (uuid.UUID, error) {
	runID := uuid.New()
	startedAt := time.Now().UTC()

	log.Info().Str("run_id", runID.String()).Msg("reconciler: starting run")

	// Insert the run as 'running'.
	if err := w.insertRun(ctx, runID, startedAt); err != nil {
		log.Error().Err(err).Msg("reconciler: failed to insert run record")
		return runID, fmt.Errorf("insert reconciliation run: %w", err)
	}

	// Step 1: Count check.
	pgCount, err := w.txRepo.Count(ctx)
	if err != nil {
		return runID, w.failRun(ctx, runID, fmt.Errorf("postgres count: %w", err))
	}

	esCount, err := esindex.CountDocuments(ctx, w.esClient)
	if err != nil {
		return runID, w.failRun(ctx, runID, fmt.Errorf("es count: %w", err))
	}

	diff := pgCount - esCount

	log.Info().
		Str("run_id", runID.String()).
		Int64("pg_count", pgCount).
		Int64("es_count", esCount).
		Int64("diff", diff).
		Msg("reconciler: count check complete")

	if diff == 0 {
		// In sync — write successful run and return.
		return runID, w.completeRun(ctx, runID, pgCount, esCount, 0, "in_sync", nil)
	}

	// Step 2: Sample diff (only when drift is detected).
	log.Warn().
		Str("run_id", runID.String()).
		Int64("diff", diff).
		Msg("reconciler: drift detected, running sample diff")

	diffs, err := w.sampleDiff(ctx)
	if err != nil {
		log.Error().Err(err).Msg("reconciler: sample diff failed")
		// Non-fatal — still record the drift.
		diffs = []domain.DiffItem{}
	}

	diffCount := len(diffs)
	status := "drift_detected"

	log.Warn().
		Str("run_id", runID.String()).
		Int("sample_diffs", diffCount).
		Msg("reconciler: drift_detected — check reconciliation_runs table for details")

	return runID, w.completeRun(ctx, runID, pgCount, esCount, diffCount, status, diffs)
}

// sampleDiff fetches the most recent sampleSize transaction IDs from Postgres,
// then checks which ones exist in Elasticsearch using the Multi Get API.
func (w *Worker) sampleDiff(ctx context.Context) ([]domain.DiffItem, error) {
	// Get most-recent IDs from Postgres.
	pgIDs, err := w.txRepo.ListIDs(ctx, sampleSize)
	if err != nil {
		return nil, fmt.Errorf("list postgres ids: %w", err)
	}

	if len(pgIDs) == 0 {
		return nil, nil
	}

	// Batch-check which IDs exist in ES.
	esFound, err := esindex.MGetDocuments(ctx, w.esClient, pgIDs)
	if err != nil {
		return nil, fmt.Errorf("mget es documents: %w", err)
	}

	var diffs []domain.DiffItem

	// postgres_only: IDs in Postgres but not in ES.
	for _, id := range pgIDs {
		if !esFound[id] {
			diffs = append(diffs, domain.DiffItem{
				TxID:   id,
				Source: "postgres_only",
			})
		}
	}

	// es_only: IDs in ES but not in our Postgres sample.
	// (Less common, but important for data integrity.)
	pgIDSet := make(map[string]bool, len(pgIDs))
	for _, id := range pgIDs {
		pgIDSet[id] = true
	}
	for id := range esFound {
		if !pgIDSet[id] {
			diffs = append(diffs, domain.DiffItem{
				TxID:   id,
				Source: "es_only",
			})
		}
	}

	return diffs, nil
}

// insertRun creates a new reconciliation_runs record with status 'running'.
func (w *Worker) insertRun(ctx context.Context, runID uuid.UUID, startedAt time.Time) error {
	_, err := w.pool.Exec(ctx, `
		INSERT INTO reconciliation_runs (id, started_at, status)
		VALUES ($1, $2, 'running')
	`, runID, startedAt)
	if err != nil {
		return fmt.Errorf("insert reconciliation run: %w", err)
	}
	return nil
}

// completeRun updates the run record with the final results.
func (w *Worker) completeRun(
	ctx context.Context,
	runID uuid.UUID,
	pgCount, esCount int64,
	diffCount int,
	status string,
	diffs []domain.DiffItem,
) error {
	var diffsJSON []byte
	if diffs != nil {
		var err error
		diffsJSON, err = json.Marshal(diffs)
		if err != nil {
			diffsJSON = []byte("[]")
		}
	}
	if len(diffsJSON) == 0 || string(diffsJSON) == "null" {
		diffsJSON = []byte("[]")
	}

	_, err := w.pool.Exec(ctx, `
		UPDATE reconciliation_runs
		SET completed_at   = now(),
		    postgres_count = $2,
		    es_count       = $3,
		    diff_count     = $4,
		    status         = $5,
		    sample_diffs   = $6
		WHERE id = $1
	`, runID, pgCount, esCount, diffCount, status, diffsJSON)
	if err != nil {
		return fmt.Errorf("update reconciliation run: %w", err)
	}
	return nil
}

// failRun updates the run record as 'error'.
func (w *Worker) failRun(ctx context.Context, runID uuid.UUID, originalErr error) error {
	_, err := w.pool.Exec(ctx, `
		UPDATE reconciliation_runs
		SET completed_at   = now(),
		    status         = 'error',
		    error_message  = $2
		WHERE id = $1
	`, runID, originalErr.Error())
	if err != nil {
		log.Error().Err(err).Msg("reconciler: failed to update run to error status")
	}
	return originalErr
}

// GetLastRun fetches the most recent reconciliation run for the status endpoint.
func (w *Worker) GetLastRun(ctx context.Context) (*domain.ReconciliationRun, error) {
	row := w.pool.QueryRow(ctx, `
		SELECT id, started_at, completed_at, postgres_count, es_count,
		       diff_count, status, sample_diffs, error_message
		FROM reconciliation_runs
		ORDER BY started_at DESC
		LIMIT 1
	`)

	var run domain.ReconciliationRun
	var diffsJSON []byte
	var errMsg *string

	err := row.Scan(
		&run.ID, &run.StartedAt, &run.CompletedAt,
		&run.PostgresCount, &run.ESCount,
		&run.DiffCount, &run.Status, &diffsJSON, &errMsg,
	)
	if err != nil {
		return nil, nil // No runs yet.
	}

	if errMsg != nil {
		run.ErrorMessage = *errMsg
	}
	if len(diffsJSON) > 0 && string(diffsJSON) != "null" {
		_ = json.Unmarshal(diffsJSON, &run.SampleDiffs)
	}

	return &run, nil
}

// GetDiffs fetches sample diffs from the most recent drift_detected run.
func (w *Worker) GetDiffs(ctx context.Context, limit int) ([]domain.DiffItem, error) {
	row := w.pool.QueryRow(ctx, `
		SELECT sample_diffs
		FROM reconciliation_runs
		WHERE status = 'drift_detected'
		ORDER BY started_at DESC
		LIMIT 1
	`)

	var diffsJSON []byte
	if err := row.Scan(&diffsJSON); err != nil {
		return nil, nil
	}

	if len(diffsJSON) == 0 || string(diffsJSON) == "null" {
		return []domain.DiffItem{}, nil
	}

	var diffs []domain.DiffItem
	if err := json.Unmarshal(diffsJSON, &diffs); err != nil {
		return nil, fmt.Errorf("unmarshal sample diffs: %w", err)
	}

	if limit > 0 && len(diffs) > limit {
		diffs = diffs[:limit]
	}
	return diffs, nil
}
