package raft

import (
	"errors"
	"testing"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// testStorageWithEntries returns a MemoryStorage preloaded with ents.
func testStorageWithEntries(t *testing.T, ents ...*pb.Entry) *MemoryStorage {
	t.Helper()

	ms := NewMemoryStorage()
	if len(ents) > 0 {
		if err := ms.Append(ents); err != nil {
			t.Fatalf("MemoryStorage.Append(%s): %v", testEntryDigest(ents), err)
		}
	}
	return ms
}

func testRaftLog(t *testing.T, ms *MemoryStorage) *raftLog {
	t.Helper()

	l, err := newLog(ms, noLimit)
	if err != nil {
		t.Fatalf("newLog: %v", err)
	}
	return l
}

func testNewRaftLog(t *testing.T, ents ...*pb.Entry) *raftLog {
	t.Helper()
	return testRaftLog(t, testStorageWithEntries(t, ents...))
}

func TestRaftLogMaybeAppend(t *testing.T) {
	// The AppendEntries consistency check: the follower only accepts entries
	// whose predecessor it already holds at the leader's term. That check is
	// what inductively guarantees the Log Matching Property.
	tests := []struct {
		name         string
		index        uint64 // prevLogIndex
		logTerm      uint64 // prevLogTerm
		committed    uint64 // the leader's commit index
		ents         []*pb.Entry
		wantLastNewI uint64
		wantOK       bool
		wantLog      string
		wantCommit   uint64
	}{
		{
			name:         "appends after a matching tail",
			index:        3,
			logTerm:      3,
			ents:         []*pb.Entry{testEntry(4, 4)},
			wantLastNewI: 4,
			wantOK:       true,
			wantLog:      "[1/1 2/2 3/3 4/4]",
		},
		{
			name:         "empty append still confirms the match",
			index:        3,
			logTerm:      3,
			wantLastNewI: 3,
			wantOK:       true,
			wantLog:      "[1/1 2/2 3/3]",
		},
		{
			name:         "already present entries are not re-appended",
			index:        1,
			logTerm:      1,
			ents:         []*pb.Entry{testEntry(2, 2)},
			wantLastNewI: 2,
			wantOK:       true,
			wantLog:      "[1/1 2/2 3/3]",
		},
		{
			name:         "conflicting suffix is replaced",
			index:        1,
			logTerm:      1,
			ents:         []*pb.Entry{testEntry(2, 4), testEntry(3, 4)},
			wantLastNewI: 3,
			wantOK:       true,
			wantLog:      "[1/1 2/4 3/4]",
		},
		{
			name:    "term mismatch is rejected",
			index:   3,
			logTerm: 2,
			ents:    []*pb.Entry{testEntry(4, 4)},
			wantOK:  false,
			wantLog: "[1/1 2/2 3/3]",
		},
		{
			name:    "prevLogIndex beyond the log is rejected",
			index:   4,
			logTerm: 4,
			ents:    []*pb.Entry{testEntry(5, 4)},
			wantOK:  false,
			wantLog: "[1/1 2/2 3/3]",
		},
		{
			name:         "commit index is capped at the last new entry",
			index:        3,
			logTerm:      3,
			committed:    100,
			ents:         []*pb.Entry{testEntry(4, 4)},
			wantLastNewI: 4,
			wantOK:       true,
			wantLog:      "[1/1 2/2 3/3 4/4]",
			wantCommit:   4,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l := testNewRaftLog(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 3))

			lastnewi, ok := l.maybeAppend(tc.index, tc.logTerm, tc.committed, tc.ents)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			if lastnewi != tc.wantLastNewI {
				t.Errorf("lastnewi = %d, want %d", lastnewi, tc.wantLastNewI)
			}
			if got := testEntryDigest(l.allEntries()); got != tc.wantLog {
				t.Errorf("log = %s, want %s", got, tc.wantLog)
			}
			if l.committed != tc.wantCommit {
				t.Errorf("committed = %d, want %d", l.committed, tc.wantCommit)
			}
		})
	}
}

func TestRaftLogFindConflict(t *testing.T) {
	// findConflict locates the first entry the log disagrees with, which is
	// where truncation must begin. Returning 0 for a fully matching batch keeps
	// a retransmitted AppendEntries from needlessly rewriting the log.
	tests := []struct {
		name string
		ents []*pb.Entry
		want uint64
	}{
		{"no entries", nil, 0},
		{"matching prefix", []*pb.Entry{testEntry(1, 1), testEntry(2, 2)}, 0},
		{"matching whole log", []*pb.Entry{testEntry(1, 1), testEntry(2, 2), testEntry(3, 3)}, 0},
		{"term differs mid-batch", []*pb.Entry{testEntry(1, 1), testEntry(2, 5)}, 2},
		{"extends past the end", []*pb.Entry{testEntry(4, 4)}, 4},
		{"matching then extending", []*pb.Entry{testEntry(3, 3), testEntry(4, 4)}, 4},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l := testNewRaftLog(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 3))
			if got := l.findConflict(tc.ents); got != tc.want {
				t.Errorf("findConflict(%s) = %d, want %d", testEntryDigest(tc.ents), got, tc.want)
			}
		})
	}
}

func TestRaftLogFindConflictByTerm(t *testing.T) {
	// Walking back by term instead of by index turns AppendEntries backtracking
	// from O(entries) round trips into O(terms).
	l := testNewRaftLog(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 3))

	tests := []struct {
		name      string
		index     uint64
		term      uint64
		wantIndex uint64
		wantTerm  uint64
	}{
		{"index already at or below the term", 3, 3, 3, 3},
		{"skips one term", 3, 2, 2, 2},
		{"skips two terms", 3, 1, 1, 1},
		{"falls through to the dummy entry", 3, 0, 0, 0},
		{"index we no longer hold", 5, 3, 5, 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotIndex, gotTerm := l.findConflictByTerm(tc.index, tc.term)
			if gotIndex != tc.wantIndex || gotTerm != tc.wantTerm {
				t.Errorf("findConflictByTerm(%d, %d) = (%d, %d), want (%d, %d)",
					tc.index, tc.term, gotIndex, gotTerm, tc.wantIndex, tc.wantTerm)
			}
		})
	}
}

func TestRaftLogIsUpToDate(t *testing.T) {
	// Section 5.4.1. "Up to date" compares the last term first and only then
	// the length, because a longer log from an older term may contain entries
	// that were never committed.
	l := testNewRaftLog(t, testEntry(1, 1), testEntry(2, 2))

	tests := []struct {
		name  string
		index uint64
		term  uint64
		want  bool
	}{
		{"identical log", 2, 2, true},
		{"same term, shorter", 1, 2, false},
		{"same term, longer", 3, 2, true},
		{"higher term, shorter", 1, 3, true},
		{"lower term, longer", 3, 1, false},
		{"empty log", 0, 0, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := l.isUpToDate(tc.index, tc.term); got != tc.want {
				t.Errorf("isUpToDate(%d, %d) = %v, want %v", tc.index, tc.term, got, tc.want)
			}
		})
	}
}

func TestRaftLogMaybeCommit(t *testing.T) {
	// Section 5.4.2. Counting replicas is only valid for entries of the current
	// term; an older entry replicated on a majority can still be overwritten.
	tests := []struct {
		name       string
		maxIndex   uint64
		term       uint64
		want       bool
		wantCommit uint64
	}{
		{"commits an entry of the current term", 2, 2, true, 2},
		{"refuses an entry from an earlier term", 1, 2, false, 0},
		{"refuses when the term does not match the log", 2, 1, false, 0},
		{"refuses an index at or below the commit index", 0, 1, false, 0},
		{"refuses an index the log does not hold", 5, 2, false, 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l := testNewRaftLog(t, testEntry(1, 1), testEntry(2, 2))
			if got := l.maybeCommit(tc.maxIndex, tc.term); got != tc.want {
				t.Errorf("maybeCommit(%d, %d) = %v, want %v", tc.maxIndex, tc.term, got, tc.want)
			}
			if l.committed != tc.wantCommit {
				t.Errorf("committed = %d, want %d", l.committed, tc.wantCommit)
			}
		})
	}

	t.Run("committing twice is a no-op", func(t *testing.T) {
		l := testNewRaftLog(t, testEntry(1, 1), testEntry(2, 2))
		if !l.maybeCommit(2, 2) {
			t.Fatal("first maybeCommit returned false")
		}
		if l.maybeCommit(2, 2) {
			t.Error("second maybeCommit returned true, want false: the index did not advance")
		}
	})
}

func TestRaftLogNextEnts(t *testing.T) {
	// nextEnts is the hand-off to the state machine: everything committed but
	// not yet applied, and nothing else. Applying an entry twice would break
	// state machine safety just as surely as skipping one.
	l := testNewRaftLog(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 3))

	if l.hasNextEnts() {
		t.Error("hasNextEnts = true with nothing committed, want false")
	}
	if got := l.nextEnts(); got != nil {
		t.Errorf("nextEnts = %s, want none", testEntryDigest(got))
	}

	l.commitTo(2)
	if !l.hasNextEnts() {
		t.Fatal("hasNextEnts = false after committing, want true")
	}
	if got := testEntryDigest(l.nextEnts()); got != "[1/1 2/2]" {
		t.Errorf("nextEnts = %s, want [1/1 2/2]", got)
	}

	l.appliedTo(1)
	if got := testEntryDigest(l.nextEnts()); got != "[2/2]" {
		t.Errorf("nextEnts = %s, want [2/2] after applying index 1", got)
	}

	l.appliedTo(2)
	if l.hasNextEnts() {
		t.Error("hasNextEnts = true with everything committed applied, want false")
	}
	if got := l.nextEnts(); got != nil {
		t.Errorf("nextEnts = %s, want none", testEntryDigest(got))
	}
}

func TestUnstableTruncateAndAppend(t *testing.T) {
	// The unstable tail is where a follower absorbs a new leader's entries
	// before they are durable, so it must handle a clean extension, a full
	// replacement and a partial rewrite identically to the durable log.
	tests := []struct {
		name       string
		offset     uint64
		entries    []*pb.Entry
		toAppend   []*pb.Entry
		wantOffset uint64
		wantLog    string
	}{
		{
			name:       "append after the end",
			offset:     5,
			entries:    []*pb.Entry{testEntry(5, 1)},
			toAppend:   []*pb.Entry{testEntry(6, 1), testEntry(7, 1)},
			wantOffset: 5,
			wantLog:    "[5/1 6/1 7/1]",
		},
		{
			name:       "replace everything held",
			offset:     5,
			entries:    []*pb.Entry{testEntry(5, 1), testEntry(6, 1)},
			toAppend:   []*pb.Entry{testEntry(4, 2), testEntry(5, 2)},
			wantOffset: 4,
			wantLog:    "[4/2 5/2]",
		},
		{
			name:       "replace a suffix",
			offset:     5,
			entries:    []*pb.Entry{testEntry(5, 1), testEntry(6, 1), testEntry(7, 1)},
			toAppend:   []*pb.Entry{testEntry(6, 2)},
			wantOffset: 5,
			wantLog:    "[5/1 6/2]",
		},
		{
			name:       "appending nothing changes nothing",
			offset:     5,
			entries:    []*pb.Entry{testEntry(5, 1)},
			wantOffset: 5,
			wantLog:    "[5/1]",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u := unstable{offset: tc.offset, entries: tc.entries}
			u.truncateAndAppend(tc.toAppend)

			if u.offset != tc.wantOffset {
				t.Errorf("offset = %d, want %d", u.offset, tc.wantOffset)
			}
			if got := testEntryDigest(u.entries); got != tc.wantLog {
				t.Errorf("entries = %s, want %s", got, tc.wantLog)
			}
		})
	}
}

func TestUnstableStableTo(t *testing.T) {
	// The term check guards against a stale Advance from a superseded Ready:
	// without it, entries a new leader had already replaced could be dropped as
	// if they were safely persisted.
	tests := []struct {
		name       string
		index      uint64
		term       uint64
		wantOffset uint64
		wantLog    string
	}{
		{"matching term drops the prefix", 5, 1, 6, "[6/1]"},
		{"matching term drops everything", 6, 1, 7, "[]"},
		{"mismatched term is ignored", 6, 2, 5, "[5/1 6/1]"},
		{"index below the offset is ignored", 4, 1, 5, "[5/1 6/1]"},
		{"index past the end is ignored", 9, 1, 5, "[5/1 6/1]"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u := unstable{offset: 5, entries: []*pb.Entry{testEntry(5, 1), testEntry(6, 1)}}
			u.stableTo(tc.index, tc.term)

			if u.offset != tc.wantOffset {
				t.Errorf("offset = %d, want %d", u.offset, tc.wantOffset)
			}
			if got := testEntryDigest(u.entries); got != tc.wantLog {
				t.Errorf("entries = %s, want %s", got, tc.wantLog)
			}
		})
	}
}

func TestUnstableRestore(t *testing.T) {
	// Restoring a snapshot replaces the whole in-memory tail: the entries it
	// covers are now represented by the snapshot itself.
	u := unstable{offset: 5, entries: []*pb.Entry{testEntry(5, 1), testEntry(6, 1)}}
	snap := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: 10, Term: 2}}

	u.restore(snap)

	if u.offset != 11 {
		t.Errorf("offset = %d, want 11 (one past the snapshot index)", u.offset)
	}
	if len(u.entries) != 0 {
		t.Errorf("entries = %s, want none", testEntryDigest(u.entries))
	}
	if first, ok := u.maybeFirstIndex(); !ok || first != 11 {
		t.Errorf("maybeFirstIndex = (%d, %v), want (11, true)", first, ok)
	}
	if last, ok := u.maybeLastIndex(); !ok || last != 10 {
		t.Errorf("maybeLastIndex = (%d, %v), want (10, true)", last, ok)
	}
	if term, ok := u.maybeTerm(10); !ok || term != 2 {
		t.Errorf("maybeTerm(10) = (%d, %v), want (2, true)", term, ok)
	}
	if _, ok := u.maybeTerm(9); ok {
		t.Error("maybeTerm(9) succeeded, want false: index 9 is inside the snapshot")
	}

	u.stableSnapTo(10)
	if u.snapshot != nil {
		t.Error("snapshot still pending after stableSnapTo, want it cleared")
	}
}

func TestRaftLogSlice(t *testing.T) {
	// slice must stitch the durable prefix and the in-memory tail into one
	// view; callers never care which side of the boundary an entry sits on.
	l := testNewRaftLog(t, testEntry(1, 1), testEntry(2, 1), testEntry(3, 1))
	l.append([]*pb.Entry{testEntry(4, 2), testEntry(5, 2)})

	t.Run("spans the storage boundary", func(t *testing.T) {
		ents, err := l.slice(2, 6, noLimit)
		if err != nil {
			t.Fatalf("slice: %v", err)
		}
		if got := testEntryDigest(ents); got != "[2/1 3/1 4/2 5/2]" {
			t.Errorf("slice(2,6) = %s, want [2/1 3/1 4/2 5/2]", got)
		}
	})

	t.Run("entirely in storage", func(t *testing.T) {
		ents, err := l.slice(1, 3, noLimit)
		if err != nil {
			t.Fatalf("slice: %v", err)
		}
		if got := testEntryDigest(ents); got != "[1/1 2/1]" {
			t.Errorf("slice(1,3) = %s, want [1/1 2/1]", got)
		}
	})

	t.Run("entirely unstable", func(t *testing.T) {
		ents, err := l.slice(4, 6, noLimit)
		if err != nil {
			t.Fatalf("slice: %v", err)
		}
		if got := testEntryDigest(ents); got != "[4/2 5/2]" {
			t.Errorf("slice(4,6) = %s, want [4/2 5/2]", got)
		}
	})

	t.Run("below the first index is compacted", func(t *testing.T) {
		ms := testStorageWithEntries(t, testEntry(1, 1), testEntry(2, 1), testEntry(3, 1))
		if err := ms.Compact(2); err != nil {
			t.Fatalf("Compact: %v", err)
		}
		compacted := testRaftLog(t, ms)
		if _, err := compacted.slice(1, 3, noLimit); !errors.Is(err, ErrCompacted) {
			t.Errorf("slice below the first index: err = %v, want ErrCompacted", err)
		}
	})

	t.Run("size limit always yields one entry", func(t *testing.T) {
		// Returning nothing would stall replication forever on a log whose
		// first entry alone exceeds the limit.
		ents, err := l.slice(2, 6, 1)
		if err != nil {
			t.Fatalf("slice: %v", err)
		}
		if len(ents) != 1 {
			t.Fatalf("slice(2,6,maxSize=1) = %s, want exactly one entry", testEntryDigest(ents))
		}
		if ents[0].Index != 2 {
			t.Errorf("first entry index = %d, want 2", ents[0].Index)
		}
	})
}

func TestLimitSize(t *testing.T) {
	ents := []*pb.Entry{testEntry(1, 1), testEntry(2, 1), testEntry(3, 1)}

	tests := []struct {
		name    string
		ents    []*pb.Entry
		maxSize uint64
		wantLen int
	}{
		{"no entries", nil, noLimit, 0},
		{"no limit keeps everything", ents, noLimit, 3},
		// A zero budget must still yield one entry, otherwise a large entry
		// could never be replicated.
		{"zero budget keeps one entry", ents, 0, 1},
		{"single entry over budget is kept", ents[:1], 0, 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := limitSize(tc.ents, tc.maxSize); len(got) != tc.wantLen {
				t.Errorf("limitSize = %s, want %d entries", testEntryDigest(got), tc.wantLen)
			}
		})
	}
}

func TestRaftLogTerm(t *testing.T) {
	// The term of the entry preceding the first available one must stay
	// answerable after compaction, because it is the prevLogTerm of the oldest
	// AppendEntries the leader can still send.
	ms := testStorageWithEntries(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 3))
	if err := ms.Compact(2); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	l := testRaftLog(t, ms)

	if _, err := l.term(1); !errors.Is(err, ErrCompacted) {
		t.Errorf("term(1) err = %v, want ErrCompacted", err)
	}
	if got, err := l.term(2); err != nil || got != 2 {
		t.Errorf("term(2) = (%d, %v), want (2, nil): the compact point is still answerable", got, err)
	}
	if got, err := l.term(3); err != nil || got != 3 {
		t.Errorf("term(3) = (%d, %v), want (3, nil)", got, err)
	}
	if _, err := l.term(4); !errors.Is(err, ErrCompacted) {
		t.Errorf("term(4) err = %v, want ErrCompacted", err)
	}

	if got := l.zeroTermOnErrCompacted(1); got != 0 {
		t.Errorf("zeroTermOnErrCompacted(1) = %d, want 0", got)
	}
	if got := l.lastTerm(); got != 3 {
		t.Errorf("lastTerm = %d, want 3", got)
	}
	if l.committed != 2 || l.applied != 2 {
		t.Errorf("committed/applied = %d/%d, want 2/2 after restoring from a compacted store",
			l.committed, l.applied)
	}
}
