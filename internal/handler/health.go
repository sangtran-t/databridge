package handler

import (
	"net/http"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sangtran-t/databridge/internal/docs"
	esutil "github.com/sangtran-t/databridge/internal/elasticsearch"
	pgutil "github.com/sangtran-t/databridge/internal/postgres"
)

const replicationSlotName = "databridge_outbox_slot"

// HealthHandler handles the /health endpoint.
type HealthHandler struct {
	pool     *pgxpool.Pool
	esClient *elasticsearch.Client
}

// NewHealthHandler creates a new HealthHandler.
func NewHealthHandler(pool *pgxpool.Pool, esClient *elasticsearch.Client) *HealthHandler {
	return &HealthHandler{
		pool:     pool,
		esClient: esClient,
	}
}

// Health handles GET /health.
//
//	@Summary		Health check
//	@Description	Checks connectivity to PostgreSQL and Elasticsearch, and monitors the Debezium replication slot WAL lag.
//	@Description	Returns 200 if all critical checks pass, 503 if any critical check fails.
//	@Description	Replication slot lag is informational — it does not affect the overall status.
//	@Tags			system
//	@Produce		json
//	@Success		200	{object}	docs.HealthCheckResponse	"All checks passed"
//	@Failure		503	{object}	docs.HealthCheckResponse	"One or more checks failed"
//	@Router			/health [get]
func (h *HealthHandler) Health(c *gin.Context) {
	ctx := c.Request.Context()
	checks := gin.H{}
	allOK := true

	// Postgres check.
	if err := pgutil.HealthCheck(ctx, h.pool); err != nil {
		checks["postgres"] = "error: " + err.Error()
		allOK = false
	} else {
		checks["postgres"] = "ok"
	}

	// Elasticsearch check.
	if err := esutil.HealthCheck(h.esClient); err != nil {
		checks["elasticsearch"] = "error: " + err.Error()
		allOK = false
	} else {
		checks["elasticsearch"] = "ok"
	}

	// Replication slot lag check (informational — does not affect overall status).
	lag, err := pgutil.ReplicationSlotLag(ctx, h.pool, replicationSlotName)
	if err != nil {
		checks["replication_slot"] = gin.H{
			"status": "error",
			"lag":    err.Error(),
		}
	} else {
		checks["replication_slot"] = gin.H{
			"status": "ok",
			"lag":    lag,
		}
	}

	status := "ok"
	httpStatus := http.StatusOK
	if !allOK {
		status = "degraded"
		httpStatus = http.StatusServiceUnavailable
	}

	c.JSON(httpStatus, gin.H{
		"status": status,
		"checks": checks,
	})
}

// Ensure docs package is used.
var _ = docs.HealthCheckResponse{}
