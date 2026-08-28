package wal

import (
	"os"
	"path/filepath"
	"testing"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// entriesFrom builds a contiguous run of entries for the given term.
func entriesFrom(first, count, term uint64) []*pb.Entry {
	out := make([]*pb.Entry, 0, count)
	for i := uint64(0); i < count; i++ {
		out = append(out, &pb.Entry{
			Index: first + i,
			Term:  term,
			Type:  pb.EntryType_ENTRY_TYPE_NORMAL,
			Data:  []byte{byte(first + i)},
		})
	}
	return out
}

func snapshotAt(index, term uint64) *pb.Snapshot {
	return &pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{Index: index, Term: term, Voters: []uint64{1, 2, 3}},
		Data:     []byte("state"),
	}
}

// TestFallbackSnapshotKeepsLogContiguous is a regression test.
//
// Retaining several snapshots is only useful if an older one is actually
// usable when the newest turns out to be corrupt. Releasing log segments based
// on the newest snapshot destroyed exactly the entries an older snapshot would
// need, so the fallback either failed to open at all or, worse, opened having
// silently dropped committed entries. Segments are now released only once the
// oldest retained snapshot covers them.
func TestFallbackSnapshotKeepsLogContiguous(t *testing.T) {
	dir := t.TempDir()

	w, _, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	if err := w.Save(&pb.HardState{Term: 1, Vote: 1, Commit: 10}, entriesFrom(1, 10, 1)); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := w.SaveSnapshot(snapshotAt(10, 1)); err != nil {
		t.Fatalf("snapshot at 10: %v", err)
	}
	if err := w.Save(&pb.HardState{Term: 1, Vote: 1, Commit: 20}, entriesFrom(11, 10, 1)); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := w.SaveSnapshot(snapshotAt(15, 1)); err != nil {
		t.Fatalf("snapshot at 15: %v", err)
	}
	if err := w.Save(&pb.HardState{Term: 1, Vote: 1, Commit: 25}, entriesFrom(21, 5, 1)); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := w.SaveSnapshot(snapshotAt(20, 1)); err != nil {
		t.Fatalf("snapshot at 20: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	corruptSnapshotAt(t, dir, 20)

	_, state, err := Open(dir)
	if err != nil {
		t.Fatalf("open after corrupting the newest snapshot: %v", err)
	}
	if got := state.Snapshot.GetMetadata().GetIndex(); got != 15 {
		t.Fatalf("recovered snapshot index %d, want the fallback snapshot at 15", got)
	}
	if len(state.Entries) == 0 {
		t.Fatal("no entries recovered, so the entries after the fallback snapshot were lost")
	}
	if got := state.Entries[0].Index; got != 16 {
		t.Fatalf("entries start at index %d, want 16 so they join the snapshot at 15", got)
	}
	if got := state.Entries[len(state.Entries)-1].Index; got != 25 {
		t.Fatalf("entries end at index %d, want 25", got)
	}
	if state.HardState.GetCommit() != 25 {
		t.Fatalf("recovered commit %d, want 25", state.HardState.GetCommit())
	}
}

// TestOpenRejectsLogWithNoCoveringSnapshot checks that an unrecoverable hole
// is reported rather than silently accepted. Starting up as if the missing
// entries never existed would lose committed writes.
func TestOpenRejectsLogWithNoCoveringSnapshot(t *testing.T) {
	dir := t.TempDir()

	w, _, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := w.Save(&pb.HardState{Term: 2, Commit: 5}, entriesFrom(1, 5, 2)); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := w.SaveSnapshot(snapshotAt(5, 2)); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if err := w.Save(&pb.HardState{Term: 2, Commit: 8}, entriesFrom(6, 3, 2)); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Losing the only snapshot leaves entries starting at 6 with nothing to
	// account for indexes 1 to 5.
	corruptSnapshotAt(t, dir, 5)

	if _, _, err := Open(dir); err == nil {
		t.Fatal("expected Open to refuse a log with an uncovered prefix")
	}
}

// corruptSnapshotAt flips a payload byte in the snapshot file for the given
// index, so its checksum no longer matches.
func corruptSnapshotAt(t *testing.T, dir string, index uint64) {
	t.Helper()

	names, err := listSnapshots(dir)
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}
	for _, name := range names {
		got, err := snapshotIndexFromName(name)
		if err != nil {
			t.Fatalf("parse snapshot name %q: %v", name, err)
		}
		if got != index {
			continue
		}
		path := filepath.Join(dir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read snapshot: %v", err)
		}
		if len(data) <= 8 {
			t.Fatalf("snapshot %s is too small to corrupt", name)
		}
		data[len(data)-1] ^= 0xFF
		if err := os.WriteFile(path, data, 0o640); err != nil {
			t.Fatalf("write snapshot: %v", err)
		}
		return
	}
	t.Fatalf("no snapshot found at index %d", index)
}
