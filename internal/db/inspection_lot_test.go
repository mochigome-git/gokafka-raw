package db

import (
	"encoding/json"
	"testing"

	"gokafka-raw/internal/model"
)

func TestParseInspectionLot(t *testing.T) {
	raw := `{"tenant_id":"t","device_id":"d","kind":"inspection_lot",
		"started_at":"2026-12-21T13:57:19.633","ended_at":"2026-12-21T14:46:03.7",
		"output":{"lot_key":11147,"save_no":11146,"lot_no":"L-12637962","lot_no_raw":"L-12637962  THIS JR NO USE E.A",
		"job_name":"SDC220","total_defects":5,"row_hash":"abc","detail":{"rank_a":[2,0,0,0,0,0,0,0,0,3]}}}`
	var msg model.TelemetryMessage
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		t.Fatal(err)
	}
	out, err := ParseInspectionLot(msg)
	if err != nil {
		t.Fatal(err)
	}
	if *out.LotKey != 11147 || out.LotNo != "L-12637962" || out.JobName != "SDC220" {
		t.Fatalf("unexpected %+v", out)
	}
	if !msg.StartedAtLocal || !msg.EndedAtLocal {
		t.Fatal("wall-clock times should be flagged local")
	}
}

func TestParseInspectionLotRejectsMissingKey(t *testing.T) {
	for name, raw := range map[string]string{
		"no lot_key":    `{"tenant_id":"t","device_id":"d","started_at":"2026-12-21T13:57:19","output":{"lot_no":"x"}}`,
		"no device":     `{"tenant_id":"t","started_at":"2026-12-21T13:57:19","output":{"lot_key":1}}`,
		"no started_at": `{"tenant_id":"t","device_id":"d","output":{"lot_key":1}}`,
		"no output":     `{"tenant_id":"t","device_id":"d","started_at":"2026-12-21T13:57:19"}`,
	} {
		var msg model.TelemetryMessage
		if err := json.Unmarshal([]byte(raw), &msg); err != nil {
			t.Fatal(err)
		}
		if _, err := ParseInspectionLot(msg); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
