package service

import (
	"testing"
	"time"

	"go.uber.org/zap"
)

// Shutdown with nothing in flight and no committer started must return
// promptly and report a clean drain.
func TestShutdownIdle(t *testing.T) {
	s := NewKafkaService(nil, zap.NewNop().Sugar(), nil, nil)
	start := time.Now()
	if !s.Shutdown(time.Second) {
		t.Fatal("expected clean drain")
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatal("Shutdown blocked")
	}
	if s.insertCtx.Err() != nil {
		t.Fatal("insert ctx must not be cancelled on a clean drain")
	}
}

// Pending messages that never finish: Shutdown times out, then cancels
// in-flight inserts.
func TestShutdownTimeoutCancelsInserts(t *testing.T) {
	s := NewKafkaService(nil, zap.NewNop().Sugar(), nil, nil)
	s.pending.Add(1)
	defer s.pending.Done()
	if s.Shutdown(50 * time.Millisecond) {
		t.Fatal("expected timeout")
	}
	if s.insertCtx.Err() == nil {
		t.Fatal("insert ctx should be cancelled after drain timeout")
	}
}
