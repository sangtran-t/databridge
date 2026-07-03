package handler

import (
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
	"github.com/shopspring/decimal"

	"github.com/sangtran-t/databridge/internal/docs"
	"github.com/sangtran-t/databridge/internal/domain"
	"github.com/sangtran-t/databridge/internal/outbox"
	"github.com/sangtran-t/databridge/internal/repository"
)

// TransactionHandler handles HTTP requests for transaction CRUD operations.
type TransactionHandler struct {
	repo         repository.TransactionRepository
	outboxWriter *outbox.Writer
}

// NewTransactionHandler creates a new TransactionHandler.
func NewTransactionHandler(repo repository.TransactionRepository, writer *outbox.Writer) *TransactionHandler {
	return &TransactionHandler{
		repo:         repo,
		outboxWriter: writer,
	}
}

// createTransactionRequest is the request body for creating a transaction.
// Amount is validated as a string to preserve decimal precision.
type createTransactionRequest struct {
	SenderID   string         `json:"sender_id"   binding:"required"`
	ReceiverID string         `json:"receiver_id" binding:"required"`
	Amount     string         `json:"amount"      binding:"required"`
	Currency   string         `json:"currency"    binding:"required,len=3"`
	TxType     domain.TxType  `json:"tx_type"     binding:"required,oneof=CASH_IN CASH_OUT DEBIT PAYMENT TRANSFER"`
	Metadata   map[string]any `json:"metadata"`
}

// Create handles POST /api/v1/transactions.
//
//	@Summary		Create a transaction
//	@Description	Atomically writes a new transaction and its outbox event to PostgreSQL in a single transaction.
//	@Description	The event is then picked up by Debezium → Kafka → Indexer → Elasticsearch.
//	@Tags			transactions
//	@Accept			json
//	@Produce		json
//	@Param			body	body		docs.CreateTransactionRequest	true	"Transaction payload"
//	@Success		201		{object}	docs.TransactionResponse		"Transaction created"
//	@Failure		422		{object}	docs.ErrorResponse				"Validation error"
//	@Failure		500		{object}	docs.ErrorResponse				"Internal server error"
//	@Router			/api/v1/transactions [post]
func (h *TransactionHandler) Create(c *gin.Context) {
	var req createTransactionRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusUnprocessableEntity, gin.H{"error": err.Error()})
		return
	}

	// Parse amount as decimal.
	amount, err := decimal.NewFromString(req.Amount)
	if err != nil || !amount.IsPositive() {
		c.JSON(http.StatusUnprocessableEntity, gin.H{"error": "amount must be a positive decimal number"})
		return
	}

	// Parse metadata into TxMetadata struct.
	meta := parseMeta(req.Metadata)

	now := time.Now().UTC()
	tx := &domain.Transaction{
		ID:            uuid.New(),
		ReferenceCode: generateReferenceCode(),
		SenderID:      req.SenderID,
		ReceiverID:    req.ReceiverID,
		Amount:        amount,
		Currency:      req.Currency,
		TxType:        req.TxType,
		Status:        domain.TxStatusCompleted,
		Metadata:      meta,
		CreatedAt:     now,
		UpdatedAt:     now,
	}

	if err := h.outboxWriter.WriteTransaction(c.Request.Context(), tx); err != nil {
		log.Error().Err(err).Str("tx_id", tx.ID.String()).Msg("create transaction failed")
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to create transaction"})
		return
	}

	log.Info().
		Str("tx_id", tx.ID.String()).
		Float64("amount", func() float64 { f, _ := amount.Float64(); return f }()).
		Str("type", string(tx.TxType)).
		Msg("transaction created")

	c.JSON(http.StatusCreated, tx)
}

// GetByID handles GET /api/v1/transactions/:id.
//
//	@Summary		Get a transaction by ID
//	@Description	Fetches a single transaction directly from PostgreSQL (source of truth).
//	@Tags			transactions
//	@Produce		json
//	@Param			id	path		string					true	"Transaction UUID"	example(550e8400-e29b-41d4-a716-446655440000)
//	@Success		200	{object}	docs.TransactionResponse	"Transaction found"
//	@Failure		400	{object}	docs.ErrorResponse			"Invalid UUID"
//	@Failure		404	{object}	docs.ErrorResponse			"Transaction not found"
//	@Failure		500	{object}	docs.ErrorResponse			"Internal server error"
//	@Router			/api/v1/transactions/{id} [get]
func (h *TransactionHandler) GetByID(c *gin.Context) {
	idStr := c.Param("id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid transaction id"})
		return
	}

	tx, err := h.repo.GetByID(c.Request.Context(), id)
	if err != nil {
		log.Error().Err(err).Str("id", idStr).Msg("get transaction failed")
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to fetch transaction"})
		return
	}
	if tx == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "transaction not found"})
		return
	}

	c.JSON(http.StatusOK, tx)
}

// generateReferenceCode generates a unique transaction reference code.
func generateReferenceCode() string {
	return fmt.Sprintf("TXN-%s", uuid.New().String())
}

// parseMeta converts a map[string]any to a TxMetadata struct.
func parseMeta(raw map[string]any) domain.TxMetadata {
	var meta domain.TxMetadata
	if raw == nil {
		return meta
	}

	if v, ok := raw["step"]; ok {
		if f, ok := v.(float64); ok {
			step := int(f)
			meta.Step = &step
		}
	}
	if v, ok := raw["old_balance_sender"]; ok {
		if f, ok := v.(float64); ok {
			meta.OldBalanceSender = &f
		}
	}
	if v, ok := raw["new_balance_sender"]; ok {
		if f, ok := v.(float64); ok {
			meta.NewBalanceSender = &f
		}
	}
	if v, ok := raw["old_balance_receiver"]; ok {
		if f, ok := v.(float64); ok {
			meta.OldBalanceReceiver = &f
		}
	}
	if v, ok := raw["new_balance_receiver"]; ok {
		if f, ok := v.(float64); ok {
			meta.NewBalanceReceiver = &f
		}
	}
	if v, ok := raw["is_fraud"]; ok {
		if b, ok := v.(bool); ok {
			meta.IsFraud = &b
		}
	}
	if v, ok := raw["is_flagged"]; ok {
		if b, ok := v.(bool); ok {
			meta.IsFlagged = &b
		}
	}

	return meta
}

// Ensure docs package is used (imported for swag annotation types).
var _ = docs.CreateTransactionRequest{}
