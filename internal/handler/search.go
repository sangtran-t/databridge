package handler

import (
	"net/http"
	"strconv"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog/log"

	"github.com/sangtran-t/databridge/internal/docs"
	esindex "github.com/sangtran-t/databridge/internal/elasticsearch"
	"github.com/sangtran-t/databridge/internal/search"
)

// SearchHandler handles full-text and faceted search queries against Elasticsearch.
type SearchHandler struct {
	esClient *elasticsearch.Client
}

// NewSearchHandler creates a new SearchHandler.
func NewSearchHandler(esClient *elasticsearch.Client) *SearchHandler {
	return &SearchHandler{esClient: esClient}
}

// Search handles GET /api/v1/transactions/search.
//
//	@Summary		Search transactions
//	@Description	Full-text and faceted search against Elasticsearch. All query parameters are optional.
//	@Description	Results are sorted by created_at DESC.
//	@Tags			transactions
//	@Produce		json
//	@Param			q			query		string	false	"Full-text query across sender_id, receiver_id, reference_code"
//	@Param			sender_id	query		string	false	"Exact match on sender ID"					example(C1234567890)
//	@Param			receiver_id	query		string	false	"Exact match on receiver ID"				example(M9876543210)
//	@Param			tx_type		query		string	false	"Transaction type filter"					Enums(CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER)
//	@Param			status		query		string	false	"Transaction status filter"					Enums(pending, completed, failed, reversed)
//	@Param			min_amount	query		number	false	"Minimum transaction amount (inclusive)"	example(1000)
//	@Param			max_amount	query		number	false	"Maximum transaction amount (inclusive)"	example(50000)
//	@Param			from		query		string	false	"Start of date range (ISO 8601)"			example(2026-01-01T00:00:00Z)
//	@Param			to			query		string	false	"End of date range (ISO 8601)"				example(2026-12-31T23:59:59Z)
//	@Param			is_fraud	query		boolean	false	"Filter by fraud label"
//	@Param			page		query		int		false	"Page number (1-based, default 1)"			example(1)
//	@Param			page_size	query		int		false	"Results per page (default 20, max 100)"	example(20)
//	@Success		200			{object}	docs.SearchResponse		"Search results"
//	@Failure		400			{object}	docs.ErrorResponse		"Invalid query parameter"
//	@Failure		500			{object}	docs.ErrorResponse		"Elasticsearch error"
//	@Router			/api/v1/transactions/search [get]
func (h *SearchHandler) Search(c *gin.Context) {
	params := search.Params{
		Q:          c.Query("q"),
		SenderID:   c.Query("sender_id"),
		ReceiverID: c.Query("receiver_id"),
		TxType:     c.Query("tx_type"),
		Status:     c.Query("status"),
		From:       c.Query("from"),
		To:         c.Query("to"),
	}

	// Parse numeric params.
	if v := c.Query("min_amount"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			params.MinAmount = f
		}
	}
	if v := c.Query("max_amount"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			params.MaxAmount = f
		}
	}
	if v := c.Query("page"); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			params.Page = i
		}
	}
	if v := c.Query("page_size"); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			params.PageSize = i
		}
	}

	// Parse is_fraud boolean.
	if v := c.Query("is_fraud"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			params.IsFraud = &b
		}
	}

	if err := params.Normalize(); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	query := search.BuildQuery(params)

	result, err := esindex.Search(c.Request.Context(), h.esClient, query)
	if err != nil {
		log.Error().Err(err).Msg("search failed")
		c.JSON(http.StatusInternalServerError, gin.H{"error": "search failed"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"total":     result.Total,
		"page":      params.Page,
		"page_size": params.PageSize,
		"took_ms":   result.TookMs,
		"results":   result.Results,
	})
}

// Ensure docs package is used.
var _ = docs.SearchResponse{}
