package search

import (
	"fmt"
	"time"
)

// Params holds all supported search filter parameters.
// All fields are optional; zero values mean "no filter".
type Params struct {
	Q          string  // full-text query across sender_id, receiver_id, reference_code
	SenderID   string
	ReceiverID string
	TxType     string  // CASH_IN | CASH_OUT | DEBIT | PAYMENT | TRANSFER
	Status     string  // pending | completed | failed | reversed
	MinAmount  float64
	MaxAmount  float64
	From       string  // ISO 8601 datetime string
	To         string  // ISO 8601 datetime string
	IsFraud    *bool
	Page       int     // 1-based, default 1
	PageSize   int     // default 20, max 100
}

// Normalize applies defaults and validates Params.
func (p *Params) Normalize() error {
	if p.Page < 1 {
		p.Page = 1
	}
	if p.PageSize < 1 {
		p.PageSize = 20
	}
	if p.PageSize > 100 {
		p.PageSize = 100
	}

	// Validate time strings if provided.
	if p.From != "" {
		if _, err := time.Parse(time.RFC3339, p.From); err != nil {
			return fmt.Errorf("invalid 'from' time format (use ISO 8601): %w", err)
		}
	}
	if p.To != "" {
		if _, err := time.Parse(time.RFC3339, p.To); err != nil {
			return fmt.Errorf("invalid 'to' time format (use ISO 8601): %w", err)
		}
	}

	return nil
}

// BuildQuery constructs an Elasticsearch bool query from the given Params.
// Returns a map ready to be JSON-marshalled as the request body.
func BuildQuery(p Params) map[string]any {
	var mustClauses []map[string]any
	var filterClauses []map[string]any

	// Full-text search via multi_match.
	if p.Q != "" {
		mustClauses = append(mustClauses, map[string]any{
			"multi_match": map[string]any{
				"query":  p.Q,
				"fields": []string{"sender_id", "receiver_id", "reference_code"},
			},
		})
	}

	// Keyword filters (exact match).
	if p.SenderID != "" {
		filterClauses = append(filterClauses, termFilter("sender_id", p.SenderID))
	}
	if p.ReceiverID != "" {
		filterClauses = append(filterClauses, termFilter("receiver_id", p.ReceiverID))
	}
	if p.TxType != "" {
		filterClauses = append(filterClauses, termFilter("tx_type", p.TxType))
	}
	if p.Status != "" {
		filterClauses = append(filterClauses, termFilter("status", p.Status))
	}

	// Fraud flag filter.
	if p.IsFraud != nil {
		filterClauses = append(filterClauses, map[string]any{
			"term": map[string]any{"metadata.is_fraud": *p.IsFraud},
		})
	}

	// Amount range filter.
	if p.MinAmount > 0 || p.MaxAmount > 0 {
		amountRange := map[string]any{}
		if p.MinAmount > 0 {
			amountRange["gte"] = p.MinAmount
		}
		if p.MaxAmount > 0 {
			amountRange["lte"] = p.MaxAmount
		}
		filterClauses = append(filterClauses, map[string]any{
			"range": map[string]any{"amount": amountRange},
		})
	}

	// Date range filter.
	if p.From != "" || p.To != "" {
		dateRange := map[string]any{}
		if p.From != "" {
			dateRange["gte"] = p.From
		}
		if p.To != "" {
			dateRange["lte"] = p.To
		}
		filterClauses = append(filterClauses, map[string]any{
			"range": map[string]any{"created_at": dateRange},
		})
	}

	// Assemble bool query.
	boolQuery := map[string]any{}
	if len(mustClauses) > 0 {
		boolQuery["must"] = mustClauses
	}
	if len(filterClauses) > 0 {
		boolQuery["filter"] = filterClauses
	}

	// If no clauses, match all.
	if len(mustClauses) == 0 && len(filterClauses) == 0 {
		boolQuery["must"] = []map[string]any{{"match_all": map[string]any{}}}
	}

	// Pagination: ES uses zero-based offset.
	from := (p.Page - 1) * p.PageSize

	return map[string]any{
		"query": map[string]any{"bool": boolQuery},
		"from":  from,
		"size":  p.PageSize,
		"sort":  []map[string]any{{"created_at": map[string]any{"order": "desc"}}},
	}
}

// termFilter creates a simple keyword term filter clause.
func termFilter(field, value string) map[string]any {
	return map[string]any{
		"term": map[string]any{field: value},
	}
}
