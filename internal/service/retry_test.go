package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"gokafka-raw/internal/db"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestIsRetryable(t *testing.T) {
	var m map[string]any
	jsonErr := json.Unmarshal([]byte(`[1,2]`), &m)
	cases := []struct {
		err  error
		want bool
	}{
		{errors.New("connection reset"), true},
		{&pgconn.PgError{Code: "08006"}, true},
		{&pgconn.PgError{Code: "23505"}, false},
		{db.ErrAlreadyProcessed, false},
		{fmt.Errorf("wrap: %w", jsonErr), false},
		{json.Unmarshal([]byte(`{bad`), &m), false},
	}
	for i, c := range cases {
		if got := isRetryable(c.err); got != c.want {
			t.Errorf("case %d (%v): got %v want %v", i, c.err, got, c.want)
		}
	}
}
