// db/inspection_lot.go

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

// inspectionLotOutput is the "output" section of a kind=inspection_lot post
// (sent by the lot list reader for the FUTEC inspection machine).
type inspectionLotOutput struct {
	LotKey       *int64          `json:"lot_key"` // ロット番号(ハード): fixed per lot, survives a rename
	SaveNo       *int64          `json:"save_no"` // 保存番号 (lot_key - 1 on the FUTEC)
	LotNoRaw     string          `json:"lot_no_raw"`
	LotNo        string          `json:"lot_no"`
	LotNote      string          `json:"lot_note"`
	JobName      string          `json:"job_name"`
	LineDeviceID string          `json:"line_device_id"`
	TotalDefects *int64          `json:"total_defects"`
	StartLenM    *float64        `json:"start_len_m"`
	EndLenM      *float64        `json:"end_len_m"`
	RowHash      string          `json:"row_hash"`
	Detail       json.RawMessage `json:"detail"`
}

// ParseInspectionLot pulls the fields the upsert needs out of a post.
// Exported so the routing code can validate before queueing.
func ParseInspectionLot(msg model.TelemetryMessage) (inspectionLotOutput, error) {
	var out inspectionLotOutput
	if len(msg.Output) == 0 {
		return out, errors.New("inspection_lot: empty output")
	}
	if err := json.Unmarshal(msg.Output, &out); err != nil {
		return out, fmt.Errorf("inspection_lot: bad output: %w", err)
	}
	if out.LotKey == nil {
		return out, errors.New("inspection_lot: missing output.lot_key")
	}
	if msg.DeviceID == nil || *msg.DeviceID == "" {
		return out, errors.New("inspection_lot: missing device_id")
	}
	if msg.StartedAt == nil {
		return out, errors.New("inspection_lot: missing started_at")
	}
	return out, nil
}

// UpsertInspectionLot keeps ONE row per (tenant_id, device_id, lot_key) in
// production.inspection_lot. The edge re-sends a lot whenever its row in
// the machine's lot list changes (an operator renaming the lot number, the
// end time arriving, counts growing), and this updates the existing row in
// place. A repeat of the same content (redelivery, edge restart) changes
// nothing: the WHERE on row_hash skips the update, so revision and
// updated_at only move on a real change.
//
// Every post also goes to telemetry_raw (see kafka.go), which keeps the
// full history of what each lot looked like over time.
func UpsertInspectionLot(ctx context.Context, pool *pgxpool.Pool, msg model.TelemetryMessage, logger *zap.SugaredLogger) error {
	if msg.TenantID == "" {
		return ErrSkipped
	}
	out, err := ParseInspectionLot(msg)
	if err != nil {
		return err
	}

	detail, _ := model.ValidateJSON(out.Detail)
	detail = sanitizeRawJSON(detail)

	startedText := jobTimeText(*msg.StartedAt, msg.StartedAtLocal)
	var endedText *string
	if msg.EndedAt != nil {
		s := jobTimeText(*msg.EndedAt, msg.EndedAtLocal)
		endedText = &s
	}

	_, err = pool.Exec(ctx, `
    INSERT INTO production.inspection_lot
        (tenant_id, device_id, line_device_id, lot_key, save_no,
         lot_no, lot_no_raw, lot_note, job_name,
         started_at, ended_at,
         start_len_m, end_len_m, total_defects, detail, row_hash)
    VALUES ($1, $2, $3, $4, $5,
        $6, $7, $8, $9,
        CASE WHEN $17::boolean
             THEN ($10::text)::timestamp AT TIME ZONE public.tenant_timezone($1::uuid)
             ELSE ($10::text)::timestamptz END,
        CASE WHEN $11::text IS NULL THEN NULL
             WHEN $18::boolean
             THEN ($11::text)::timestamp AT TIME ZONE public.tenant_timezone($1::uuid)
             ELSE ($11::text)::timestamptz END,
        $12, $13, $14, $15, $16)
    ON CONFLICT (tenant_id, device_id, lot_key) DO UPDATE SET
        line_device_id = COALESCE(EXCLUDED.line_device_id, production.inspection_lot.line_device_id),
        save_no        = EXCLUDED.save_no,
        lot_no         = EXCLUDED.lot_no,
        lot_no_raw     = EXCLUDED.lot_no_raw,
        lot_note       = EXCLUDED.lot_note,
        job_name       = EXCLUDED.job_name,
        started_at     = EXCLUDED.started_at,
        ended_at       = EXCLUDED.ended_at,
        start_len_m    = EXCLUDED.start_len_m,
        end_len_m      = EXCLUDED.end_len_m,
        total_defects  = EXCLUDED.total_defects,
        detail         = EXCLUDED.detail,
        row_hash       = EXCLUDED.row_hash,
        revision       = production.inspection_lot.revision + 1,
        updated_at     = now()
    WHERE production.inspection_lot.row_hash IS DISTINCT FROM EXCLUDED.row_hash
`,
		msg.TenantID, *msg.DeviceID, nullUUID(&out.LineDeviceID), *out.LotKey, out.SaveNo,
		strings.TrimSpace(out.LotNo), out.LotNoRaw, strings.TrimSpace(out.LotNote), strings.TrimSpace(out.JobName),
		startedText, endedText,
		out.StartLenM, out.EndLenM, out.TotalDefects, nullableJSON(detail), out.RowHash,
		msg.StartedAtLocal, msg.EndedAtLocal,
	)
	if err != nil {
		logger.Errorw("failed to upsert inspection lot", "device_id", *msg.DeviceID, "lot_key", *out.LotKey, "error", err)
		return err
	}
	return nil
}
