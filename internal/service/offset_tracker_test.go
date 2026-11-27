package service

import "testing"

func TestOffsetTrackerContiguousOutOfOrder(t *testing.T) {
	tr := newOffsetTracker()
	for o := int64(10); o <= 13; o++ {
		tr.registerRead(0, o)
	}
	if got := tr.markDone(0, 11); got != -1 {
		t.Fatalf("11 before 10: got %d", got)
	}
	if got := tr.markDone(0, 10); got != 11 {
		t.Fatalf("want 11, got %d", got)
	}
	if got := tr.markDone(0, 13); got != -1 {
		t.Fatalf("13 before 12: got %d", got)
	}
	if got := tr.markDone(0, 12); got != 13 {
		t.Fatalf("want 13, got %d", got)
	}
}

// Offset gaps (compaction / transaction markers) must not stall commits.
func TestOffsetTrackerGap(t *testing.T) {
	tr := newOffsetTracker()
	tr.registerRead(0, 5)
	tr.registerRead(0, 9) // 6..8 never delivered
	if got := tr.markDone(0, 5); got != 5 {
		t.Fatalf("want 5, got %d", got)
	}
	if got := tr.markDone(0, 9); got != 9 {
		t.Fatalf("gap stalled commit: got %d", got)
	}
}

func TestOffsetTrackerRewind(t *testing.T) {
	tr := newOffsetTracker()
	tr.registerRead(0, 100)
	tr.registerRead(0, 101)
	if !tr.registerRead(0, 50) {
		t.Fatal("expected resync on rewind")
	}
	if got := tr.markDone(0, 100); got != -1 {
		t.Fatalf("stale offset must be ignored, got %d", got)
	}
	if got := tr.markDone(0, 50); got != 50 {
		t.Fatalf("want 50, got %d", got)
	}
}

func TestOffsetTrackerPartitionsIndependent(t *testing.T) {
	tr := newOffsetTracker()
	tr.registerRead(0, 1)
	tr.registerRead(1, 1)
	if got := tr.markDone(1, 1); got != 1 {
		t.Fatalf("want 1, got %d", got)
	}
	if got := tr.markDone(2, 1); got != -1 {
		t.Fatalf("unknown partition: got %d", got)
	}
}
