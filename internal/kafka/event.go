package kafka

import (
	"strconv"
	"time"

	"github.com/sangtran-t/databridge/internal/domain"
)

// TransactionEvent is the payload structure produced by Debezium's Outbox Event Router.
// Debezium reads the `payload` column from the outbox table (which is a full JSON snapshot
// of the domain.Transaction) and routes it to the topic.
//
// With `expand.json.payload=true` and `value.converter.schemas.enable=false`,
// the Kafka record value is the raw JSON of the transaction snapshot.
type TransactionEvent struct {
	ID            string             `json:"id"`
	ReferenceCode string             `json:"reference_code"`
	SenderID      string             `json:"sender_id"`
	ReceiverID    string             `json:"receiver_id"`
	Amount        string             `json:"amount"`  // decimal as string to avoid float precision loss
	Currency      string             `json:"currency"`
	TxType        string             `json:"tx_type"`
	Status        string             `json:"status"`
	Metadata      domain.TxMetadata  `json:"metadata"`
	CreatedAt     time.Time          `json:"created_at"`
	UpdatedAt     time.Time          `json:"updated_at"`

	// Debezium ExtractNewRecordState adds these fields when `add.fields=op,ts_ms` is set.
	Op   string `json:"__op,omitempty"`
	TsMs int64  `json:"__ts_ms,omitempty"`
}

// ToESDocument converts a Kafka TransactionEvent to an Elasticsearch document.
// The indexed_at timestamp is set to the current time.
func (e *TransactionEvent) ToESDocument() domain.ESDocument {
	meta := domain.ESMetadata{}

	if e.Metadata.Step != nil {
		meta.Step = *e.Metadata.Step
	}
	if e.Metadata.OldBalanceSender != nil {
		meta.OldBalanceSender = *e.Metadata.OldBalanceSender
	}
	if e.Metadata.NewBalanceSender != nil {
		meta.NewBalanceSender = *e.Metadata.NewBalanceSender
	}
	if e.Metadata.OldBalanceReceiver != nil {
		meta.OldBalanceReceiver = *e.Metadata.OldBalanceReceiver
	}
	if e.Metadata.NewBalanceReceiver != nil {
		meta.NewBalanceReceiver = *e.Metadata.NewBalanceReceiver
	}
	if e.Metadata.IsFraud != nil {
		meta.IsFraud = *e.Metadata.IsFraud
	}
	if e.Metadata.IsFlagged != nil {
		meta.IsFlagged = *e.Metadata.IsFlagged
	}

	// Parse amount — stored as string in the event for decimal precision.
	amount, _ := strconv.ParseFloat(e.Amount, 64)

	return domain.ESDocument{
		ID:            e.ID,
		ReferenceCode: e.ReferenceCode,
		SenderID:      e.SenderID,
		ReceiverID:    e.ReceiverID,
		Amount:        amount,
		Currency:      e.Currency,
		TxType:        e.TxType,
		Status:        e.Status,
		Metadata:      meta,
		CreatedAt:     e.CreatedAt,
		UpdatedAt:     e.UpdatedAt,
		IndexedAt:     time.Now().UTC(),
	}
}
