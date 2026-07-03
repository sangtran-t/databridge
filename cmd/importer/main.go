package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/shopspring/decimal"

	"github.com/sangtran-t/databridge/internal/config"
	"github.com/sangtran-t/databridge/internal/domain"
	pgutil "github.com/sangtran-t/databridge/internal/postgres"
	"github.com/sangtran-t/databridge/internal/outbox"
)

// PaySim CSV column indices (0-based).
// Header: step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud
const (
	colStep            = 0
	colType            = 1
	colAmount          = 2
	colNameOrig        = 3
	colOldBalanceOrg   = 4
	colNewBalanceOrig  = 5
	colNameDest        = 6
	colOldBalanceDest  = 7
	colNewBalanceDest  = 8
	colIsFraud         = 9
	colIsFlaggedFraud  = 10
)

// txTypeMap maps PaySim type strings to domain TxType values.
var txTypeMap = map[string]domain.TxType{
	"CASH_IN":   domain.TxTypeCashIn,
	"CASH_OUT":  domain.TxTypeCashOut,
	"DEBIT":     domain.TxTypeDebit,
	"PAYMENT":   domain.TxTypePayment,
	"TRANSFER":  domain.TxTypeTransfer,
}

func main() {
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	var (
		filePath  string
		batchSize int
		limit     int
	)

	flag.StringVar(&filePath, "file", "", "Path to PaySim CSV file (required)")
	flag.IntVar(&batchSize, "batch-size", 500, "Number of rows per Postgres transaction")
	flag.IntVar(&limit, "limit", 0, "Maximum number of rows to import (0 = no limit)")
	flag.Parse()

	if filePath == "" {
		log.Fatal().Msg("--file is required")
	}

	cfg, err := config.Load()
	if err != nil {
		log.Fatal().Err(err).Msg("load config")
	}

	ctx := context.Background()

	pool, err := pgutil.NewPool(ctx, cfg.DBDSN)
	if err != nil {
		log.Fatal().Err(err).Msg("connect to postgres")
	}
	defer pool.Close()

	if err := importCSV(ctx, pool, filePath, batchSize, limit); err != nil {
		log.Fatal().Err(err).Msg("import failed")
	}
}

func importCSV(ctx context.Context, pool *pgxpool.Pool, filePath string, batchSize, limit int) error {
	f, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("open csv file: %w", err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	reader.LazyQuotes = true

	// Skip header row.
	if _, err := reader.Read(); err != nil {
		return fmt.Errorf("read csv header: %w", err)
	}

	writer := outbox.NewWriter(pool)

	var batch []*domain.Transaction
	totalImported := 0
	totalSkipped := 0

	log.Info().
		Str("file", filePath).
		Int("batch_size", batchSize).
		Int("limit", limit).
		Msg("starting PaySim import")

	for {
		if limit > 0 && totalImported+totalSkipped >= limit {
			break
		}

		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Warn().Err(err).Msg("csv read error, skipping row")
			totalSkipped++
			continue
		}

		tx, err := parseRow(row)
		if err != nil {
			log.Warn().Err(err).Msg("parse row error, skipping")
			totalSkipped++
			continue
		}

		batch = append(batch, tx)

		if len(batch) >= batchSize {
			if err := writeBatch(ctx, writer, batch); err != nil {
				return fmt.Errorf("write batch: %w", err)
			}
			totalImported += len(batch)
			batch = batch[:0]

			if totalImported%10000 == 0 {
				log.Info().
					Int("imported", totalImported).
					Int("skipped", totalSkipped).
					Msg("import progress")
			}
		}
	}

	// Flush remaining rows.
	if len(batch) > 0 {
		if err := writeBatch(ctx, writer, batch); err != nil {
			return fmt.Errorf("write final batch: %w", err)
		}
		totalImported += len(batch)
	}

	log.Info().
		Int("total_imported", totalImported).
		Int("total_skipped", totalSkipped).
		Msg("import complete")

	return nil
}

// writeBatch inserts each transaction in the batch atomically (each with its outbox event).
// Note: Each transaction is its own Postgres transaction to maintain correctness.
// Batch-level atomicity is NOT needed here — partial success is acceptable for import.
func writeBatch(ctx context.Context, writer *outbox.Writer, batch []*domain.Transaction) error {
	for _, tx := range batch {
		if err := writer.WriteTransaction(ctx, tx); err != nil {
			return fmt.Errorf("write transaction %s: %w", tx.ReferenceCode, err)
		}
	}
	return nil
}

// parseRow converts a PaySim CSV row to a domain.Transaction.
func parseRow(row []string) (*domain.Transaction, error) {
	if len(row) < 11 {
		return nil, fmt.Errorf("expected 11 columns, got %d", len(row))
	}

	txType, ok := txTypeMap[row[colType]]
	if !ok {
		return nil, fmt.Errorf("unknown tx_type: %q", row[colType])
	}

	amount, err := decimal.NewFromString(row[colAmount])
	if err != nil {
		return nil, fmt.Errorf("parse amount %q: %w", row[colAmount], err)
	}

	step, err := strconv.Atoi(row[colStep])
	if err != nil {
		return nil, fmt.Errorf("parse step %q: %w", row[colStep], err)
	}

	oldBalOrg, err := strconv.ParseFloat(row[colOldBalanceOrg], 64)
	if err != nil {
		return nil, fmt.Errorf("parse oldbalanceOrg: %w", err)
	}
	newBalOrg, err := strconv.ParseFloat(row[colNewBalanceOrig], 64)
	if err != nil {
		return nil, fmt.Errorf("parse newbalanceOrig: %w", err)
	}
	oldBalDest, err := strconv.ParseFloat(row[colOldBalanceDest], 64)
	if err != nil {
		return nil, fmt.Errorf("parse oldbalanceDest: %w", err)
	}
	newBalDest, err := strconv.ParseFloat(row[colNewBalanceDest], 64)
	if err != nil {
		return nil, fmt.Errorf("parse newbalanceDest: %w", err)
	}

	isFraud, _ := strconv.ParseBool(row[colIsFraud])
	isFlagged, _ := strconv.ParseBool(row[colIsFlaggedFraud])

	now := time.Now().UTC()
	id := uuid.New()

	tx := &domain.Transaction{
		ID:            id,
		ReferenceCode: fmt.Sprintf("TXN-%s", id.String()),
		SenderID:      row[colNameOrig],
		ReceiverID:    row[colNameDest],
		Amount:        amount,
		Currency:      "USD",
		TxType:        txType,
		Status:        domain.TxStatusCompleted,
		Metadata: domain.TxMetadata{
			Step:               &step,
			OldBalanceSender:   &oldBalOrg,
			NewBalanceSender:   &newBalOrg,
			OldBalanceReceiver: &oldBalDest,
			NewBalanceReceiver: &newBalDest,
			IsFraud:            &isFraud,
			IsFlagged:          &isFlagged,
		},
		CreatedAt: now,
		UpdatedAt: now,
	}

	return tx, nil
}
