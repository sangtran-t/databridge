// Package docs provides shared response and request types used across Swagger
// annotations in the handler package. They mirror the actual runtime types so
// that swag can generate accurate OpenAPI schemas without importing domain
// structs that use types swag cannot introspect (e.g. shopspring/decimal).
package docs

import "time"

// ---- Request bodies --------------------------------------------------------

// CreateTransactionRequest is the documented request body for POST /api/v1/transactions.
// @Description Request body to create a new financial transaction.
type CreateTransactionRequest struct {
	SenderID   string                 `json:"sender_id"   example:"C1234567890"`
	ReceiverID string                 `json:"receiver_id" example:"M9876543210"`
	Amount     string                 `json:"amount"      example:"9839.64"`
	Currency   string                 `json:"currency"    example:"USD"`
	TxType     string                 `json:"tx_type"     example:"PAYMENT" enums:"CASH_IN,CASH_OUT,DEBIT,PAYMENT,TRANSFER"`
	Metadata   map[string]interface{} `json:"metadata"    swaggertype:"object"`
}

// ---- Response bodies -------------------------------------------------------

// TransactionResponse is the documented response body for a single transaction.
// @Description A financial transaction record stored in PostgreSQL.
type TransactionResponse struct {
	ID            string           `json:"id"             example:"550e8400-e29b-41d4-a716-446655440000"`
	ReferenceCode string           `json:"reference_code" example:"TXN-550e8400"`
	SenderID      string           `json:"sender_id"      example:"C1234567890"`
	ReceiverID    string           `json:"receiver_id"    example:"M9876543210"`
	Amount        string           `json:"amount"         example:"9839.64"`
	Currency      string           `json:"currency"       example:"USD"`
	TxType        string           `json:"tx_type"        example:"PAYMENT"`
	Status        string           `json:"status"         example:"completed"`
	Metadata      MetadataResponse `json:"metadata"`
	CreatedAt     time.Time        `json:"created_at"     example:"2026-07-01T10:00:00Z"`
	UpdatedAt     time.Time        `json:"updated_at"     example:"2026-07-01T10:00:00Z"`
}

// MetadataResponse holds PaySim-derived fields stored with each transaction.
type MetadataResponse struct {
	Step               *int     `json:"step,omitempty"                 example:"1"`
	OldBalanceSender   *float64 `json:"old_balance_sender,omitempty"   example:"170136.0"`
	NewBalanceSender   *float64 `json:"new_balance_sender,omitempty"   example:"160296.36"`
	OldBalanceReceiver *float64 `json:"old_balance_receiver,omitempty" example:"0.0"`
	NewBalanceReceiver *float64 `json:"new_balance_receiver,omitempty" example:"0.0"`
	IsFraud            *bool    `json:"is_fraud,omitempty"             example:"false"`
	IsFlagged          *bool    `json:"is_flagged,omitempty"           example:"false"`
}

// SearchResponse is the documented response for GET /api/v1/transactions/search.
// @Description Paginated list of transactions returned by Elasticsearch.
type SearchResponse struct {
	Total    int64                 `json:"total"     example:"6362620"`
	Page     int                   `json:"page"      example:"1"`
	PageSize int                   `json:"page_size" example:"20"`
	TookMs   int64                 `json:"took_ms"   example:"45"`
	Results  []TransactionResponse `json:"results"`
}

// ReconciliationStatusResponse is the documented response for GET /api/v1/reconciliation/status.
// @Description Result of the most recent reconciliation run.
type ReconciliationStatusResponse struct {
	LastRunAt      string `json:"last_run_at"        example:"2026-07-01T10:00:00Z"`
	PostgresCount  int64  `json:"postgres_count"     example:"6362620"`
	ESCount        int64  `json:"es_count"           example:"6362615"`
	Diff           int64  `json:"diff"               example:"5"`
	Status         string `json:"status"             example:"drift_detected" enums:"in_sync,drift_detected,running,error,no_runs"`
	NextRunInSecs  int    `json:"next_run_in_secs"   example:"180"`
}

// DiffItem represents a single discrepancy between Postgres and Elasticsearch.
// @Description A transaction ID found in one store but not the other.
type DiffItem struct {
	TxID   string `json:"tx_id"  example:"550e8400-e29b-41d4-a716-446655440000"`
	Source string `json:"source" example:"postgres_only" enums:"postgres_only,es_only"`
}

// ReconciliationDiffsResponse is the documented response for GET /api/v1/reconciliation/diffs.
// @Description List of differing transaction IDs from the most recent drift_detected run.
type ReconciliationDiffsResponse struct {
	Diffs []DiffItem `json:"diffs"`
}

// HealthCheckResponse is the documented response for GET /health.
// @Description Health status of all system components.
type HealthCheckResponse struct {
	Status string                 `json:"status"  example:"ok" enums:"ok,degraded"`
	Checks map[string]interface{} `json:"checks"  swaggertype:"object"`
}

// ErrorResponse is the documented error response body.
// @Description Standard error response returned when a request fails.
type ErrorResponse struct {
	Error string `json:"error" example:"invalid transaction id"`
}
