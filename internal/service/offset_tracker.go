package service

import "sync"

// offsetTracker ensures we only commit an offset once every earlier offset
// on that partition has also finished processing — so a crash never leaves
// a committed-but-unprocessed gap.
//
// CHANGED — gap-safe: it used to expect offsets to be strictly contiguous
// (nextCommit, nextCommit+1, ...). Kafka offsets are NOT guaranteed to be
// contiguous (log compaction, transaction control records), and a single
// missing offset stalled commits on that partition forever while the
// completed-map grew without bound. Now it tracks offsets in the order
// they were actually fetched, so a gap is simply never waited on. For
// contiguous offsets the committed values are identical to before.
type partitionTracker struct {
	mu       sync.Mutex
	order    []int64        // fetched, not yet committable, ascending
	inflight map[int64]bool // offset → finished?
	lastRead int64
	started  bool
}

type offsetTracker struct {
	mu    sync.Mutex
	parts map[int]*partitionTracker
}

func newOffsetTracker() *offsetTracker {
	return &offsetTracker{parts: make(map[int]*partitionTracker)}
}

func (t *offsetTracker) partition(p int) *partitionTracker {
	t.mu.Lock()
	defer t.mu.Unlock()
	pt, ok := t.parts[p]
	if !ok {
		pt = &partitionTracker{inflight: make(map[int64]bool)}
		t.parts[p] = pt
	}
	return pt
}

// registerRead must be called right after FetchMessage, before processing.
//
// If a fetched offset is not higher than the last one read, Kafka has
// rewound this partition (rebalance/offset reset): tracking restarts from
// the new offset. Returns true when that resync happened so the caller
// can log it (it's a useful rebalance indicator).
func (t *offsetTracker) registerRead(partition int, offset int64) (resynced bool) {
	pt := t.partition(partition)

	pt.mu.Lock()
	defer pt.mu.Unlock()
	if pt.started && offset <= pt.lastRead {
		pt.order = nil
		pt.inflight = make(map[int64]bool)
		resynced = true
	}
	pt.started = true
	pt.lastRead = offset
	pt.order = append(pt.order, offset)
	pt.inflight[offset] = false
	return resynced
}

// markDone marks an offset as fully processed (all its fan-out inserts
// are done or dead-lettered) and returns the highest offset now safe to
// commit (every earlier fetched offset is also done), or -1 if nothing
// new is committable yet. Offsets dropped by a resync are ignored.
func (t *offsetTracker) markDone(partition int, offset int64) int64 {
	t.mu.Lock()
	pt := t.parts[partition]
	t.mu.Unlock()
	if pt == nil {
		return -1
	}

	pt.mu.Lock()
	defer pt.mu.Unlock()
	if _, tracked := pt.inflight[offset]; !tracked {
		return -1
	}
	pt.inflight[offset] = true

	safe := int64(-1)
	for len(pt.order) > 0 && pt.inflight[pt.order[0]] {
		safe = pt.order[0]
		delete(pt.inflight, safe)
		pt.order = pt.order[1:]
	}
	return safe
}
