package handler

import (
	"net/http"
	"strconv"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"

	"github.com/sangtran-t/databridge/internal/docs"
	"github.com/sangtran-t/databridge/internal/reconciler"
)

// ReconciliationHandler handles HTTP requests for reconciliation status and diffs.
type ReconciliationHandler struct {
	worker *reconciler.Worker
}

// NewReconciliationHandler creates a new ReconciliationHandler.
func NewReconciliationHandler(pool *pgxpool.Pool, esClient *elasticsearch.Client) *ReconciliationHandler {
	return &ReconciliationHandler{
		worker: reconciler.NewWorker(pool, esClient),
	}
}

// Status handles GET /api/v1/reconciliation/status.
//
//	@Summary		Reconciliation status
//	@Description	Returns the most recent reconciliation run comparing PostgreSQL row count with Elasticsearch document count.
//	@Description	The reconciler runs automatically every 5 minutes.
//	@Tags			reconciliation
//	@Produce		json
//	@Success		200	{object}	docs.ReconciliationStatusResponse	"Latest reconciliation run result"
//	@Failure		500	{object}	docs.ErrorResponse					"Internal server error"
//	@Router			/api/v1/reconciliation/status [get]
func (h *ReconciliationHandler) Status(c *gin.Context) {
	run, err := h.worker.GetLastRun(c.Request.Context())
	if err != nil {
		log.Error().Err(err).Msg("get reconciliation status failed")
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to fetch reconciliation status"})
		return
	}

	if run == nil {
		c.JSON(http.StatusOK, gin.H{
			"status":  "no_runs",
			"message": "no reconciliation runs found",
		})
		return
	}

	resp := gin.H{
		"last_run_at":    run.StartedAt.Format(time.RFC3339),
		"postgres_count": run.PostgresCount,
		"es_count":       run.ESCount,
		"diff":           run.PostgresCount - run.ESCount,
		"status":         run.Status,
	}

	// Calculate approximate time until next run.
	if run.CompletedAt != nil {
		nextRun := run.CompletedAt.Add(5 * time.Minute)
		remaining := time.Until(nextRun).Seconds()
		if remaining > 0 {
			resp["next_run_in_secs"] = int(remaining)
		} else {
			resp["next_run_in_secs"] = 0
		}
	}

	c.JSON(http.StatusOK, resp)
}

// Diffs handles GET /api/v1/reconciliation/diffs.
//
//	@Summary		Reconciliation diffs
//	@Description	Returns sample transaction IDs that differ between PostgreSQL and Elasticsearch from the most recent drift_detected reconciliation run.
//	@Tags			reconciliation
//	@Produce		json
//	@Param			limit	query		int	false	"Maximum number of diffs to return (default 50)"	example(50)
//	@Success		200		{object}	docs.ReconciliationDiffsResponse	"List of differing transaction IDs"
//	@Failure		500		{object}	docs.ErrorResponse					"Internal server error"
//	@Router			/api/v1/reconciliation/diffs [get]
func (h *ReconciliationHandler) Diffs(c *gin.Context) {
	limit := 50
	if v := c.Query("limit"); v != "" {
		if i, err := strconv.Atoi(v); err == nil && i > 0 {
			limit = i
		}
	}

	diffs, err := h.worker.GetDiffs(c.Request.Context(), limit)
	if err != nil {
		log.Error().Err(err).Msg("get reconciliation diffs failed")
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to fetch diffs"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"diffs": diffs})
}

// Ensure docs package is used.
var _ = docs.ReconciliationStatusResponse{}
