package domain

import (
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

// TxType represents the type of a financial transaction.
type TxType string

const (
	TxTypeCashIn   TxType = "CASH_IN"
	TxTypeCashOut  TxType = "CASH_OUT"
	TxTypeDebit    TxType = "DEBIT"
	TxTypePayment  TxType = "PAYMENT"
	TxTypeTransfer TxType = "TRANSFER"
)

// TxStatus represents the lifecycle status of a transaction.
type TxStatus string

const (
	TxStatusPending   TxStatus = "pending"
	TxStatusCompleted TxStatus = "completed"
	TxStatusFailed    TxStatus = "failed"
	TxStatusReversed  TxStatus = "reversed"
)

// TxMetadata holds additional data from the PaySim dataset and other sources.
// All fields are optional (pointer types) to allow partial metadata.
type TxMetadata struct {
	Step               *int     `json:"step,omitempty"`
	OldBalanceSender   *float64 `json:"old_balance_sender,omitempty"`
	NewBalanceSender   *float64 `json:"new_balance_sender,omitempty"`
	OldBalanceReceiver *float64 `json:"old_balance_receiver,omitempty"`
	NewBalanceReceiver *float64 `json:"new_balance_receiver,omitempty"`
	IsFraud            *bool    `json:"is_fraud,omitempty"`
	IsFlagged          *bool    `json:"is_flagged,omitempty"`
}

// Transaction is the core domain entity representing a financial transaction.
// It is the source-of-truth stored in PostgreSQL.
type Transaction struct {
	ID            uuid.UUID       `json:"id"`
	ReferenceCode string          `json:"reference_code"`
	SenderID      string          `json:"sender_id"`
	ReceiverID    string          `json:"receiver_id"`
	Amount        decimal.Decimal `json:"amount"`
	Currency      string          `json:"currency"`
	TxType        TxType          `json:"tx_type"`
	Status        TxStatus        `json:"status"`
	Metadata      TxMetadata      `json:"metadata"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

// ESDocument is the Elasticsearch representation of a Transaction.
// It includes an additional IndexedAt field to track when it was indexed.
type ESDocument struct {
	ID            string          `json:"id"`
	ReferenceCode string          `json:"reference_code"`
	SenderID      string          `json:"sender_id"`
	ReceiverID    string          `json:"receiver_id"`
	Amount        float64         `json:"amount"`
	Currency      string          `json:"currency"`
	TxType        string          `json:"tx_type"`
	Status        string          `json:"status"`
	Metadata      ESMetadata      `json:"metadata"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
	IndexedAt     time.Time       `json:"indexed_at"`
}

// ESMetadata mirrors TxMetadata but with concrete (non-pointer) types
// matching the Elasticsearch mapping (no omitempty to avoid dynamic mapping issues).
type ESMetadata struct {
	Step               int     `json:"step"`
	OldBalanceSender   float64 `json:"old_balance_sender"`
	NewBalanceSender   float64 `json:"new_balance_sender"`
	OldBalanceReceiver float64 `json:"old_balance_receiver"`
	NewBalanceReceiver float64 `json:"new_balance_receiver"`
	IsFraud            bool    `json:"is_fraud"`
	IsFlagged          bool    `json:"is_flagged"`
}

// ToESDocument converts a domain Transaction to an Elasticsearch document.
func (t *Transaction) ToESDocument() ESDocument {
	meta := ESMetadata{}
	if t.Metadata.Step != nil {
		meta.Step = *t.Metadata.Step
	}
	if t.Metadata.OldBalanceSender != nil {
		meta.OldBalanceSender = *t.Metadata.OldBalanceSender
	}
	if t.Metadata.NewBalanceSender != nil {
		meta.NewBalanceSender = *t.Metadata.NewBalanceSender
	}
	if t.Metadata.OldBalanceReceiver != nil {
		meta.OldBalanceReceiver = *t.Metadata.OldBalanceReceiver
	}
	if t.Metadata.NewBalanceReceiver != nil {
		meta.NewBalanceReceiver = *t.Metadata.NewBalanceReceiver
	}
	if t.Metadata.IsFraud != nil {
		meta.IsFraud = *t.Metadata.IsFraud
	}
	if t.Metadata.IsFlagged != nil {
		meta.IsFlagged = *t.Metadata.IsFlagged
	}

	amountFloat, _ := t.Amount.Float64()

	return ESDocument{
		ID:            t.ID.String(),
		ReferenceCode: t.ReferenceCode,
		SenderID:      t.SenderID,
		ReceiverID:    t.ReceiverID,
		Amount:        amountFloat,
		Currency:      t.Currency,
		TxType:        string(t.TxType),
		Status:        string(t.Status),
		Metadata:      meta,
		CreatedAt:     t.CreatedAt,
		UpdatedAt:     t.UpdatedAt,
		IndexedAt:     time.Now().UTC(),
	}
}

// ReconciliationRun holds the result of a single reconciliation check.
type ReconciliationRun struct {
	ID             uuid.UUID  `json:"id"`
	StartedAt      time.Time  `json:"started_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
	PostgresCount  int64      `json:"postgres_count"`
	ESCount        int64      `json:"es_count"`
	DiffCount      int        `json:"diff_count"`
	Status         string     `json:"status"` // running | in_sync | drift_detected | error
	SampleDiffs    []DiffItem `json:"sample_diffs,omitempty"`
	ErrorMessage   string     `json:"error_message,omitempty"`
}

// DiffItem represents a single discrepancy between Postgres and Elasticsearch.
type DiffItem struct {
	TxID   string `json:"tx_id"`
	Source string `json:"source"` // "postgres_only" | "es_only"
}

// DLQEntry is a failed Kafka event stored for later inspection/retry.
type DLQEntry struct {
	ID           uuid.UUID `json:"id"`
	KafkaTopic   string    `json:"kafka_topic"`
	KafkaOffset  int64     `json:"kafka_offset"`
	Payload      []byte    `json:"payload"`
	ErrorMessage string    `json:"error_message"`
	RetryCount   int       `json:"retry_count"`
	Resolved     bool      `json:"resolved"`
	CreatedAt    time.Time `json:"created_at"`
}
