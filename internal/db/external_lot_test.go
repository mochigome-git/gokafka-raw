package db

import (
	"encoding/json"
	"testing"

	"gokafka-raw/internal/model"
)

func TestParseExternalLot(t *testing.T) {
	raw := `{"tenant_id":"t","device_id":"d","kind":"external_lot",
		"started_at":"2026-12-21T13:57:19.633","ended_at":"2026-12-21T14:46:03.7",
		"output":{"source":"futec","source_key":"11147","lot_no":"L-12637962","lot_no_raw":"L-12637962  THIS JR NO USE E.A",
		"model_name":"SDC220","defect_count":5,"row_hash":"abc","data":{"rank_a":[2,0,0,0,0,0,0,0,0,3]}}}`
	var msg model.TelemetryMessage
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		t.Fatal(err)
	}
	out, err := ParseExternalLot(msg)
	if err != nil {
		t.Fatal(err)
	}
	if out.Source != "futec" || out.SourceKey != "11147" || out.LotNo != "L-12637962" || out.ModelName != "SDC220" || *out.DefectCount != 5 {
		t.Fatalf("unexpected %+v", out)
	}
	if !msg.StartedAtLocal || !msg.EndedAtLocal {
		t.Fatal("wall-clock times should be flagged local")
	}
}

func TestParseExternalLotRejectsMissingFields(t *testing.T) {
	for name, raw := range map[string]string{
		"no source":     `{"tenant_id":"t","device_id":"d","started_at":"2026-12-21T13:57:19","output":{"source_key":"1"}}`,
		"no source_key": `{"tenant_id":"t","device_id":"d","started_at":"2026-12-21T13:57:19","output":{"source":"futec"}}`,
		"no device":     `{"tenant_id":"t","started_at":"2026-12-21T13:57:19","output":{"source":"futec","source_key":"1"}}`,
		"no started_at": `{"tenant_id":"t","device_id":"d","output":{"source":"futec","source_key":"1"}}`,
		"no output":     `{"tenant_id":"t","device_id":"d","started_at":"2026-12-21T13:57:19"}`,
	} {
		var msg model.TelemetryMessage
		if err := json.Unmarshal([]byte(raw), &msg); err != nil {
			t.Fatal(err)
		}
		if _, err := ParseExternalLot(msg); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
