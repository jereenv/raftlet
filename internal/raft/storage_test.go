package raft

import (
	"errors"
	"testing"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

func TestMemoryStorageEmpty(t *testing.T) {
	// A brand new store holds only the sentinel at index 0, so the log is
	// empty but the term of "the entry before the first" is still answerable.
	// That is what lets a leader send its very first AppendEntries with
	// prevLogIndex 0, prevLogTerm 0.
	ms := NewMemoryStorage()

	if got, err := ms.FirstIndex(); err != nil || got != 1 {
		t.Errorf("FirstIndex = (%d, %v), want (1, nil)", got, err)
	}
	if got, err := ms.LastIndex(); err != nil || got != 0 {
		t.Errorf("LastIndex = (%d, %v), want (0, nil)", got, err)
	}
	if got, err := ms.Term(0); err != nil || got != 0 {
		t.Errorf("Term(0) = (%d, %v), want (0, nil)", got, err)
	}
	if _, err := ms.Term(1); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Term(1) err = %v, want ErrUnavailable", err)
	}
	if _, err := ms.Entries(1, 2, noLimit); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Entries(1,2) err = %v, want ErrUnavailable", err)
	}

	hs, err := ms.InitialState()
	if err != nil {
		t.Fatalf("InitialState: %v", err)
	}
	if hs.GetTerm() != 0 || hs.GetVote() != None || hs.GetCommit() != 0 {
		t.Errorf("InitialState = %v, want a zero HardState", hs)
	}
}

func TestMemoryStorageEntriesAndTerm(t *testing.T) {
	ms := testStorageWithEntries(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 3))

	if got, err := ms.FirstIndex(); err != nil || got != 1 {
		t.Errorf("FirstIndex = (%d, %v), want (1, nil)", got, err)
	}
	if got, err := ms.LastIndex(); err != nil || got != 3 {
		t.Errorf("LastIndex = (%d, %v), want (3, nil)", got, err)
	}

	t.Run("entries", func(t *testing.T) {
		tests := []struct {
			name    string
			lo, hi  uint64
			wantLog string
			wantErr error
		}{
			{name: "whole log", lo: 1, hi: 4, wantLog: "[1/1 2/2 3/3]"},
			{name: "middle", lo: 2, hi: 3, wantLog: "[2/2]"},
			{name: "empty range", lo: 3, hi: 3, wantLog: "[]"},
			{name: "at or below the sentinel", lo: 0, hi: 2, wantErr: ErrCompacted},
			{name: "past the last index", lo: 2, hi: 5, wantErr: ErrUnavailable},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				ents, err := ms.Entries(tc.lo, tc.hi, noLimit)
				if tc.wantErr != nil {
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("Entries(%d,%d) err = %v, want %v", tc.lo, tc.hi, err, tc.wantErr)
					}
					return
				}
				if err != nil {
					t.Fatalf("Entries(%d,%d): %v", tc.lo, tc.hi, err)
				}
				if got := testEntryDigest(ents); got != tc.wantLog {
					t.Errorf("Entries(%d,%d) = %s, want %s", tc.lo, tc.hi, got, tc.wantLog)
				}
			})
		}
	})

	t.Run("term", func(t *testing.T) {
		tests := []struct {
			name    string
			index   uint64
			want    uint64
			wantErr error
		}{
			{name: "sentinel", index: 0, want: 0},
			{name: "first", index: 1, want: 1},
			{name: "last", index: 3, want: 3},
			{name: "past the end", index: 4, wantErr: ErrUnavailable},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				got, err := ms.Term(tc.index)
				if tc.wantErr != nil {
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("Term(%d) err = %v, want %v", tc.index, err, tc.wantErr)
					}
					return
				}
				if err != nil || got != tc.want {
					t.Errorf("Term(%d) = (%d, %v), want (%d, nil)", tc.index, got, err, tc.want)
				}
			})
		}
	})
}

func TestMemoryStorageAppend(t *testing.T) {
	t.Run("conflicting suffix is truncated", func(t *testing.T) {
		// A new leader's entries win over anything this node had at the same
		// indexes; keeping the old suffix would violate the Log Matching
		// Property.
		ms := testStorageWithEntries(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 2))

		if err := ms.Append([]*pb.Entry{testEntry(2, 5), testEntry(3, 5)}); err != nil {
			t.Fatalf("Append: %v", err)
		}

		ents, err := ms.Entries(1, 4, noLimit)
		if err != nil {
			t.Fatalf("Entries: %v", err)
		}
		if got := testEntryDigest(ents); got != "[1/1 2/5 3/5]" {
			t.Errorf("log = %s, want [1/1 2/5 3/5]", got)
		}
	})

	t.Run("shorter conflicting suffix truncates the tail", func(t *testing.T) {
		ms := testStorageWithEntries(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 2))

		if err := ms.Append([]*pb.Entry{testEntry(2, 5)}); err != nil {
			t.Fatalf("Append: %v", err)
		}

		if got, err := ms.LastIndex(); err != nil || got != 2 {
			t.Fatalf("LastIndex = (%d, %v), want (2, nil)", got, err)
		}
		ents, err := ms.Entries(1, 3, noLimit)
		if err != nil {
			t.Fatalf("Entries: %v", err)
		}
		if got := testEntryDigest(ents); got != "[1/1 2/5]" {
			t.Errorf("log = %s, want [1/1 2/5]", got)
		}
	})

	t.Run("gap is rejected", func(t *testing.T) {
		// Skipping indexes would make the log non-contiguous, and every index
		// arithmetic in the core assumes contiguity.
		ms := testStorageWithEntries(t, testEntry(1, 1), testEntry(2, 2))

		err := ms.Append([]*pb.Entry{testEntry(5, 2)})
		if !errors.Is(err, errGapInLog) {
			t.Fatalf("Append err = %v, want errGapInLog", err)
		}
		if got, err := ms.LastIndex(); err != nil || got != 2 {
			t.Errorf("LastIndex = (%d, %v), want the log unchanged at (2, nil)", got, err)
		}
	})

	t.Run("empty append is a no-op", func(t *testing.T) {
		ms := testStorageWithEntries(t, testEntry(1, 1))
		if err := ms.Append(nil); err != nil {
			t.Errorf("Append(nil): %v", err)
		}
		if got, _ := ms.LastIndex(); got != 1 {
			t.Errorf("LastIndex = %d, want 1", got)
		}
	})

	t.Run("entries covered by the snapshot are dropped", func(t *testing.T) {
		ms := NewMemoryStorage()
		if err := ms.ApplySnapshot(&pb.Snapshot{
			Metadata: &pb.SnapshotMetadata{Index: 5, Term: 4},
		}); err != nil {
			t.Fatalf("ApplySnapshot: %v", err)
		}

		// Entirely below the snapshot: nothing to do.
		if err := ms.Append([]*pb.Entry{testEntry(3, 1), testEntry(4, 1)}); err != nil {
			t.Fatalf("Append: %v", err)
		}
		if got, _ := ms.LastIndex(); got != 5 {
			t.Errorf("LastIndex = %d, want 5", got)
		}

		// Straddling the snapshot: only the part above it is kept.
		if err := ms.Append([]*pb.Entry{testEntry(4, 1), testEntry(5, 4), testEntry(6, 4)}); err != nil {
			t.Fatalf("Append: %v", err)
		}
		if got, _ := ms.LastIndex(); got != 6 {
			t.Errorf("LastIndex = %d, want 6", got)
		}
		if got, _ := ms.FirstIndex(); got != 6 {
			t.Errorf("FirstIndex = %d, want 6", got)
		}
	})
}

func TestMemoryStorageSnapshotAndCompact(t *testing.T) {
	// Compaction is what bounds the log's size. Everything below the compact
	// point must become ErrCompacted, but the compact index itself stays
	// answerable so it can serve as a prevLogTerm.
	ms := testStorageWithEntries(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 3))

	snap, err := ms.CreateSnapshot(2, []uint64{1, 2, 3}, []byte("state"))
	if err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	if snap.GetMetadata().GetIndex() != 2 || snap.GetMetadata().GetTerm() != 2 {
		t.Errorf("snapshot metadata = %v, want index 2 term 2", snap.GetMetadata())
	}

	t.Run("creating an older snapshot is refused", func(t *testing.T) {
		if _, err := ms.CreateSnapshot(2, nil, nil); !errors.Is(err, ErrSnapshotOutOfDate) {
			t.Errorf("CreateSnapshot(2) err = %v, want ErrSnapshotOutOfDate", err)
		}
		if _, err := ms.CreateSnapshot(10, nil, nil); !errors.Is(err, ErrUnavailable) {
			t.Errorf("CreateSnapshot(10) err = %v, want ErrUnavailable", err)
		}
	})

	// The entries are still there until Compact actually releases them.
	if _, err := ms.Entries(1, 3, noLimit); err != nil {
		t.Fatalf("Entries before Compact: %v", err)
	}

	if err := ms.Compact(2); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	if got, err := ms.FirstIndex(); err != nil || got != 3 {
		t.Errorf("FirstIndex = (%d, %v), want (3, nil)", got, err)
	}
	if got, err := ms.LastIndex(); err != nil || got != 3 {
		t.Errorf("LastIndex = (%d, %v), want (3, nil)", got, err)
	}
	if _, err := ms.Entries(1, 3, noLimit); !errors.Is(err, ErrCompacted) {
		t.Errorf("Entries(1,3) err = %v, want ErrCompacted", err)
	}
	if _, err := ms.Term(1); !errors.Is(err, ErrCompacted) {
		t.Errorf("Term(1) err = %v, want ErrCompacted", err)
	}
	if got, err := ms.Term(2); err != nil || got != 2 {
		t.Errorf("Term(2) = (%d, %v), want (2, nil) at the compact point", got, err)
	}
	ents, err := ms.Entries(3, 4, noLimit)
	if err != nil {
		t.Fatalf("Entries(3,4): %v", err)
	}
	if got := testEntryDigest(ents); got != "[3/3]" {
		t.Errorf("Entries(3,4) = %s, want [3/3]", got)
	}

	t.Run("compact boundaries", func(t *testing.T) {
		if err := ms.Compact(2); !errors.Is(err, ErrCompacted) {
			t.Errorf("Compact(2) again err = %v, want ErrCompacted", err)
		}
		if err := ms.Compact(10); !errors.Is(err, ErrUnavailable) {
			t.Errorf("Compact(10) err = %v, want ErrUnavailable", err)
		}
	})

	t.Run("snapshot is returned by value", func(t *testing.T) {
		got, err := ms.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		got.Metadata.Index = 99
		again, err := ms.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		if again.GetMetadata().GetIndex() != 2 {
			t.Errorf("stored snapshot index = %d, want 2: Snapshot must return a copy",
				again.GetMetadata().GetIndex())
		}
	})
}

func TestMemoryStorageApplySnapshot(t *testing.T) {
	// Installing a snapshot from the leader discards the entire local log: the
	// snapshot is authoritative for everything up to its index.
	ms := testStorageWithEntries(t, testEntry(1, 1), testEntry(2, 2), testEntry(3, 3))

	snap := &pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{Index: 5, Term: 4, Voters: []uint64{1, 2, 3}},
		Data:     []byte("state"),
	}
	if err := ms.ApplySnapshot(snap); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}

	if got, err := ms.FirstIndex(); err != nil || got != 6 {
		t.Errorf("FirstIndex = (%d, %v), want (6, nil)", got, err)
	}
	if got, err := ms.LastIndex(); err != nil || got != 5 {
		t.Errorf("LastIndex = (%d, %v), want (5, nil)", got, err)
	}
	if got, err := ms.Term(5); err != nil || got != 4 {
		t.Errorf("Term(5) = (%d, %v), want (4, nil)", got, err)
	}
	if _, err := ms.Term(3); !errors.Is(err, ErrCompacted) {
		t.Errorf("Term(3) err = %v, want ErrCompacted: the snapshot replaced it", err)
	}

	t.Run("out of date snapshots are refused", func(t *testing.T) {
		// Re-applying an older snapshot would roll the log backwards and
		// silently lose committed entries.
		if err := ms.ApplySnapshot(snap); !errors.Is(err, ErrSnapshotOutOfDate) {
			t.Errorf("re-applying err = %v, want ErrSnapshotOutOfDate", err)
		}
		older := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: 3, Term: 2}}
		if err := ms.ApplySnapshot(older); !errors.Is(err, ErrSnapshotOutOfDate) {
			t.Errorf("applying an older snapshot err = %v, want ErrSnapshotOutOfDate", err)
		}
		if got, _ := ms.LastIndex(); got != 5 {
			t.Errorf("LastIndex = %d, want it unchanged at 5", got)
		}
	})
}

func TestMemoryStorageHardState(t *testing.T) {
	// HardState is the state Raft's safety argument requires to survive a
	// crash. InitialState must hand back a copy so a caller mutating it cannot
	// corrupt what the node will recover from.
	ms := NewMemoryStorage()
	want := &pb.HardState{Term: 3, Vote: 2, Commit: 1}
	ms.SetHardState(want)

	got, err := ms.InitialState()
	if err != nil {
		t.Fatalf("InitialState: %v", err)
	}
	if got.GetTerm() != 3 || got.GetVote() != 2 || got.GetCommit() != 1 {
		t.Fatalf("InitialState = %v, want %v", got, want)
	}

	got.Term = 99
	got.Vote = 99
	got.Commit = 99

	again, err := ms.InitialState()
	if err != nil {
		t.Fatalf("InitialState: %v", err)
	}
	if again.GetTerm() != 3 || again.GetVote() != 2 || again.GetCommit() != 1 {
		t.Errorf("InitialState = %v after mutating the previous result, want %v", again, want)
	}

	// The stored copy must also be independent of the caller's argument.
	want.Term = 42
	again, err = ms.InitialState()
	if err != nil {
		t.Fatalf("InitialState: %v", err)
	}
	if again.GetTerm() != 3 {
		t.Errorf("InitialState term = %d after mutating the argument, want 3", again.GetTerm())
	}
}
