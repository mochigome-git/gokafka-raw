package db

import (
	"context"
	"errors"

	"gokafka-raw/internal/model"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// InsertLot inserts a new lot row keyed only by machine_id, matching:
//
//	INSERT INTO production.lot (machine_id) VALUES ($1)
//
// CHANGED — idempotent: the Kafka offset is claimed in
// ingest.processed_offsets in the same transaction, so a redelivered
// message (restart, rebalance, retry) no longer opens a second lot.
func InsertLot(ctx context.Context, pool *pgxpool.Pool, msg model.LotMessage,
	topic string, kafkaPartition int, kafkaOffset int64, logger *zap.SugaredLogger) error {
	const query = `INSERT INTO production.lot (machine_id) VALUES ($1)`

	if msg.MachineID == "" {
		return errors.New("lot insert: empty machine_id")
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) // no-op after a successful Commit

	if err := claimOffset(ctx, tx, topic, kafkaPartition, kafkaOffset, "lot"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, query, msg.MachineID); err != nil {
		logger.Errorw("failed to insert lot", "machine_id", msg.MachineID, "error", err)
		return err
	}
	return tx.Commit(ctx)
}
