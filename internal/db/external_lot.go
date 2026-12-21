// db/external_lot.go

package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"gokafka-raw/internal/model"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// externalLotOutput is the "output" section of a kind=external_lot post: a
// lot defined by an outside system's lot list (e.g. an inspection
// machine), not by the dashboard's own production.lot counter.
//
// Only fields every source has get a column. Anything source-specific
// (defect ranks, lengths, comments...) goes in data.
type externalLotOutput struct {
	Source       string          `json:"source"`     // e.g. "futec"
	SourceKey    string          `json:"source_key"` // the source's own id for the lot — must not change when the lot is renamed
	LotNo        string          `json:"lot_no"`     // cleaned lot number
	LotNoRaw     string          `json:"lot_no_raw"` // exactly as typed
	LotNote      string          `json:"lot_note"`
	ModelName    string          `json:"model_name"`
	LineDeviceID string          `json:"line_device_id"` // machine whose data this lot covers (optional)
	DefectCount  *float64        `json:"defect_count"`
	RowHash      string          `json:"row_hash"`
	Data         json.RawMessage `json:"data"`
}

// ParseExternalLot validates a post before it is queued.
func ParseExternalLot(msg model.TelemetryMessage) (externalLotOutput, error) {
	var out externalLotOutput
	if len(msg.Output) == 0 {
		return out, errors.New("external_lot: empty output")
	}
	if err := json.Unmarshal(msg.Output, &out); err != nil {
		return out, fmt.Errorf("external_lot: bad output: %w", err)
	}
	out.Source = strings.TrimSpace(out.Source)
	out.SourceKey = strings.TrimSpace(out.SourceKey)
	switch {
	case out.Source == "":
		return out, errors.New("external_lot: missing output.source")
	case out.SourceKey == "":
		return out, errors.New("external_lot: missing output.source_key")
	case msg.DeviceID == nil || *msg.DeviceID == "":
		return out, errors.New("external_lot: missing device_id")
	case msg.StartedAt == nil:
		return out, errors.New("external_lot: missing started_at")
	}
	return out, nil
}

// UpsertExternalLot keeps ONE row per (tenant_id, device_id, source,
// source_key) in production.external_lot. The edge re-sends a lot whenever
// its row in the source's list changes (lot renamed, end time written,
// counts updated); this updates the existing row in place. A repeat of the
// same content (redelivery, edge restart) is a no-op: the WHERE on
// row_hash skips the update, so revision and updated_at only move on a
// real change. Every post also lands in telemetry_raw as history.
func UpsertExternalLot(ctx context.Context, pool *pgxpool.Pool, msg model.TelemetryMessage, logger *zap.SugaredLogger) error {
	if msg.TenantID == "" {
		return ErrSkipped
	}
	out, err := ParseExternalLot(msg)
	if err != nil {
		return err
	}

	data, _ := model.ValidateJSON(out.Data)
	data = sanitizeRawJSON(data)

	startedText := jobTimeText(*msg.StartedAt, msg.StartedAtLocal)
	var endedText *string
	if msg.EndedAt != nil {
		s := jobTimeText(*msg.EndedAt, msg.EndedAtLocal)
		endedText = &s
	}

	_, err = pool.Exec(ctx, `
    INSERT INTO production.external_lot
        (tenant_id, device_id, source, source_key, line_device_id,
         lot_no, lot_no_raw, lot_note, model_name,
         started_at, ended_at, defect_count, data, row_hash)
    VALUES ($1, $2, $3, $4, $5,
        NULLIF($6, ''), $7, NULLIF($8, ''), NULLIF($9, ''),
        CASE WHEN $15::boolean
             THEN ($10::text)::timestamp AT TIME ZONE public.tenant_timezone($1::uuid)
             ELSE ($10::text)::timestamptz END,
        CASE WHEN $11::text IS NULL THEN NULL
             WHEN $16::boolean
             THEN ($11::text)::timestamp AT TIME ZONE public.tenant_timezone($1::uuid)
             ELSE ($11::text)::timestamptz END,
        $12, $13, $14)
    ON CONFLICT (tenant_id, device_id, source, source_key) DO UPDATE SET
        line_device_id = COALESCE(EXCLUDED.line_device_id, production.external_lot.line_device_id),
        lot_no         = EXCLUDED.lot_no,
        lot_no_raw     = EXCLUDED.lot_no_raw,
        lot_note       = EXCLUDED.lot_note,
        model_name     = EXCLUDED.model_name,
        started_at     = EXCLUDED.started_at,
        ended_at       = EXCLUDED.ended_at,
        defect_count   = EXCLUDED.defect_count,
        data           = EXCLUDED.data,
        row_hash       = EXCLUDED.row_hash,
        revision       = production.external_lot.revision + 1,
        updated_at     = now()
    WHERE production.external_lot.row_hash IS DISTINCT FROM EXCLUDED.row_hash
`,
		msg.TenantID, *msg.DeviceID, out.Source, out.SourceKey, nullUUID(&out.LineDeviceID),
		strings.TrimSpace(out.LotNo), out.LotNoRaw, strings.TrimSpace(out.LotNote), strings.TrimSpace(out.ModelName),
		startedText, endedText, out.DefectCount, nullableJSON(data), out.RowHash,
		msg.StartedAtLocal, msg.EndedAtLocal,
	)
	if err != nil {
		logger.Errorw("failed to upsert external lot", "device_id", *msg.DeviceID,
			"source", out.Source, "source_key", out.SourceKey, "error", err)
		return err
	}
	return nil
}
