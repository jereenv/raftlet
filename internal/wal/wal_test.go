package wal

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// --- helpers ---------------------------------------------------------------

// newTestEntry builds a log entry. Protobuf messages are always passed around
// as pointers: the generated structs embed internal state that go vet's
// copylocks analyser refuses to see copied by value.
func newTestEntry(term, index uint64, data string) *pb.Entry {
	return &pb.Entry{
		Term:  term,
		Index: index,
		Type:  pb.EntryType_ENTRY_TYPE_NORMAL,
		Data:  []byte(data),
	}
}

// newTestSnapshot builds a snapshot covering the log prefix up to index.
func newTestSnapshot(index, term uint64) *pb.Snapshot {
	return &pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{Index: index, Term: term, Voters: []uint64{1, 2, 3}},
		Data:     []byte(fmt.Sprintf("state@%d", index)),
	}
}

// openWAL opens dir and registers a Close so a failed test never leaks a file
// descriptor. Close is idempotent, so tests may still close explicitly.
func openWAL(t *testing.T, dir string) (*WAL, *State) {
	t.Helper()
	w, state, err := Open(dir)
	if err != nil {
		t.Fatalf("Open(%q): %v", dir, err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w, state
}

func saveWAL(t *testing.T, w *WAL, hs *pb.HardState, ents []*pb.Entry) {
	t.Helper()
	if err := w.Save(hs, ents); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

func closeWAL(t *testing.T, w *WAL) {
	t.Helper()
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func saveSnapshotWAL(t *testing.T, w *WAL, snap *pb.Snapshot) {
	t.Helper()
	if err := w.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot(index=%d): %v", snap.GetMetadata().GetIndex(), err)
	}
}

// wantEntries compares the recovered log with the expected one entry by entry.
// proto.Equal is used rather than reflect.DeepEqual because generated messages
// carry unexported bookkeeping fields that DeepEqual would compare.
func wantEntries(t *testing.T, got, want []*pb.Entry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("recovered %d entries, want %d\ngot:  %v\nwant: %v", len(got), len(want), got, want)
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			t.Errorf("entry %d mismatch:\ngot:  %v\nwant: %v", i, got[i], want[i])
		}
	}
}

// filesWithSuffix lists the WAL directory's files of one kind, oldest first.
func filesWithSuffix(t *testing.T, dir, suffix string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*"+suffix))
	if err != nil {
		t.Fatalf("glob %q in %q: %v", suffix, dir, err)
	}
	sort.Strings(matches)
	return matches
}

// payloadOffsets walks a segment's framing and returns the file offset of each
// record's protobuf payload. It deliberately re-implements the framing instead
// of calling replaySegment: a test that damages a record must know where that
// record physically is, and if the on-disk format ever changes silently this
// helper stops finding records rather than quietly following along.
func payloadOffsets(t *testing.T, path string) []int64 {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read segment %q: %v", path, err)
	}
	var offsets []int64
	for off := 0; off+recordHeaderBytes <= len(data); {
		// Header layout: crc32 (4) + payload length (4) + record type (1).
		length := int(binary.LittleEndian.Uint32(data[off+4 : off+8]))
		end := off + recordHeaderBytes + length
		if end > len(data) {
			break
		}
		offsets = append(offsets, int64(off+recordHeaderBytes))
		off = end
	}
	return offsets
}

// flipByteAt inverts one byte in place, leaving the record's stored checksum
// untouched. That is exactly what bit rot or a partially written sector looks
// like to the replayer.
func flipByteAt(t *testing.T, path string, at int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0o640)
	if err != nil {
		t.Fatalf("open %q for corruption: %v", path, err)
	}
	defer f.Close()

	var b [1]byte
	if _, err := f.ReadAt(b[:], at); err != nil {
		t.Fatalf("read byte %d of %q: %v", at, path, err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], at); err != nil {
		t.Fatalf("write byte %d of %q: %v", at, path, err)
	}
}

func mustNotExist(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected %q to have been deleted, stat error was %v", path, err)
	}
}

// --- tests -----------------------------------------------------------------

// A brand new node must be able to start against a directory that does not
// exist yet and see a completely empty Raft state.
func TestOpenEmptyDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node1", "wal")

	w, state := openWAL(t, dir)

	if state.HardState != nil {
		t.Errorf("HardState = %v, want nil on a fresh log", state.HardState)
	}
	if len(state.Entries) != 0 {
		t.Errorf("Entries = %v, want none on a fresh log", state.Entries)
	}
	if state.Snapshot != nil {
		t.Errorf("Snapshot = %v, want nil on a fresh log", state.Snapshot)
	}

	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat WAL directory: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("%q is not a directory", dir)
	}
	// The first segment is created eagerly so that Save always has somewhere
	// to append without a special case.
	if got := len(filesWithSuffix(t, dir, segmentSuffix)); got != 1 {
		t.Errorf("segment count = %d, want 1 after opening an empty directory", got)
	}

	closeWAL(t, w)
}

// The core durability promise: whatever Save returned success for is still
// there after a restart, byte for byte.
func TestSaveCloseOpenRecovers(t *testing.T) {
	dir := t.TempDir()

	hs := &pb.HardState{Term: 4, Vote: 2, Commit: 3}
	ents := []*pb.Entry{
		newTestEntry(1, 1, "alpha"),
		newTestEntry(1, 2, "beta"),
		newTestEntry(4, 3, "gamma"),
	}

	w, _ := openWAL(t, dir)
	saveWAL(t, w, hs, ents)
	closeWAL(t, w)

	_, state := openWAL(t, dir)

	if !proto.Equal(state.HardState, hs) {
		t.Errorf("HardState = %v, want %v", state.HardState, hs)
	}
	wantEntries(t, state.Entries, ents)
}

// Raft overwrites a follower's conflicting suffix in place. The same index
// therefore appears more than once in the physical log and replay must let the
// later occurrence win, otherwise a restarted follower would resurrect entries
// the leader already told it to forget.
func TestConflictingSuffixIsRewritten(t *testing.T) {
	dir := t.TempDir()

	original := []*pb.Entry{
		newTestEntry(1, 1, "one"),
		newTestEntry(1, 2, "two"),
		newTestEntry(1, 3, "old-three"),
		newTestEntry(1, 4, "old-four"),
		newTestEntry(1, 5, "old-five"),
	}

	w, _ := openWAL(t, dir)
	saveWAL(t, w, nil, original)

	// The leader for term 2 disagrees from index 3 onwards.
	saveWAL(t, w, nil, []*pb.Entry{newTestEntry(2, 3, "new-three")})
	saveWAL(t, w, nil, []*pb.Entry{
		newTestEntry(2, 4, "new-four"),
		newTestEntry(2, 5, "new-five"),
	})
	closeWAL(t, w)

	_, state := openWAL(t, dir)

	wantEntries(t, state.Entries, []*pb.Entry{
		newTestEntry(1, 1, "one"),
		newTestEntry(1, 2, "two"),
		newTestEntry(2, 3, "new-three"),
		newTestEntry(2, 4, "new-four"),
		newTestEntry(2, 5, "new-five"),
	})
}

// A crash in the middle of a write leaves a partial record at the end of the
// log. Losing it is fine (Save never returned, so nothing depended on it), but
// the prefix must survive and the log must remain writable.
func TestTornWriteDropsPartialTail(t *testing.T) {
	dir := t.TempDir()

	w, _ := openWAL(t, dir)
	saveWAL(t, w, nil, []*pb.Entry{
		newTestEntry(1, 1, "one"),
		newTestEntry(1, 2, "two"),
		newTestEntry(1, 3, "three"),
		newTestEntry(1, 4, "torn"),
	})
	closeWAL(t, w)

	segments := filesWithSuffix(t, dir, segmentSuffix)
	last := segments[len(segments)-1]
	info, err := os.Stat(last)
	if err != nil {
		t.Fatalf("stat segment: %v", err)
	}
	// Chop the tail so the final record's payload is incomplete.
	if err := os.Truncate(last, info.Size()-3); err != nil {
		t.Fatalf("truncate segment: %v", err)
	}

	w, state := openWAL(t, dir)
	wantEntries(t, state.Entries, []*pb.Entry{
		newTestEntry(1, 1, "one"),
		newTestEntry(1, 2, "two"),
		newTestEntry(1, 3, "three"),
	})

	// The log must be usable again: Raft will re-replicate index 4.
	saveWAL(t, w, nil, []*pb.Entry{
		newTestEntry(2, 4, "replacement-four"),
		newTestEntry(2, 5, "five"),
	})
	closeWAL(t, w)

	_, state = openWAL(t, dir)
	wantEntries(t, state.Entries, []*pb.Entry{
		newTestEntry(1, 1, "one"),
		newTestEntry(1, 2, "two"),
		newTestEntry(1, 3, "three"),
		newTestEntry(2, 4, "replacement-four"),
		newTestEntry(2, 5, "five"),
	})
}

// Checksums exist to catch silent corruption. The documented behaviour is that
// replay stops at the first bad record: everything from there on is discarded,
// because the reader cannot know whether the bytes after it are meaningful.
func TestChecksumMismatchTruncatesFromBadRecord(t *testing.T) {
	writeFive := func(t *testing.T, dir string) {
		t.Helper()
		w, _ := openWAL(t, dir)
		saveWAL(t, w, nil, []*pb.Entry{
			newTestEntry(1, 1, "one"),
			newTestEntry(1, 2, "two"),
			newTestEntry(1, 3, "three"),
			newTestEntry(1, 4, "four"),
			newTestEntry(1, 5, "five"),
		})
		closeWAL(t, w)
	}

	t.Run("last record", func(t *testing.T) {
		dir := t.TempDir()
		writeFive(t, dir)

		segment := filesWithSuffix(t, dir, segmentSuffix)[0]
		offsets := payloadOffsets(t, segment)
		if len(offsets) != 5 {
			t.Fatalf("scanned %d records, want 5", len(offsets))
		}
		flipByteAt(t, segment, offsets[4])

		w, state := openWAL(t, dir)
		wantEntries(t, state.Entries, []*pb.Entry{
			newTestEntry(1, 1, "one"),
			newTestEntry(1, 2, "two"),
			newTestEntry(1, 3, "three"),
			newTestEntry(1, 4, "four"),
		})

		// After discarding the damaged tail the log must still accept writes.
		saveWAL(t, w, nil, []*pb.Entry{newTestEntry(2, 5, "five-again")})
		closeWAL(t, w)

		_, state = openWAL(t, dir)
		wantEntries(t, state.Entries, []*pb.Entry{
			newTestEntry(1, 1, "one"),
			newTestEntry(1, 2, "two"),
			newTestEntry(1, 3, "three"),
			newTestEntry(1, 4, "four"),
			newTestEntry(2, 5, "five-again"),
		})
	})

	t.Run("middle record drops the tail behind it", func(t *testing.T) {
		dir := t.TempDir()
		writeFive(t, dir)

		segment := filesWithSuffix(t, dir, segmentSuffix)[0]
		offsets := payloadOffsets(t, segment)
		if len(offsets) != 5 {
			t.Fatalf("scanned %d records, want 5", len(offsets))
		}
		flipByteAt(t, segment, offsets[2])

		_, state := openWAL(t, dir)
		// Entries 4 and 5 were intact on disk but are still dropped: replay
		// cannot trust anything after the first checksum failure.
		wantEntries(t, state.Entries, []*pb.Entry{
			newTestEntry(1, 1, "one"),
			newTestEntry(1, 2, "two"),
		})
	})
}

// A snapshot replaces a log prefix. After a restart the snapshot must come
// back and the entries it covers must be gone, with the survivors starting
// exactly one past the snapshot index so the log has no hole.
func TestSnapshotRoundTrip(t *testing.T) {
	dir := t.TempDir()

	all := make([]*pb.Entry, 0, 10)
	for i := uint64(1); i <= 10; i++ {
		all = append(all, newTestEntry(1, i, fmt.Sprintf("cmd-%d", i)))
	}

	w, _ := openWAL(t, dir)
	saveWAL(t, w, &pb.HardState{Term: 1, Vote: 1, Commit: 10}, all)
	snap := newTestSnapshot(6, 1)
	saveSnapshotWAL(t, w, snap)
	closeWAL(t, w)

	_, state := openWAL(t, dir)

	if !proto.Equal(state.Snapshot, snap) {
		t.Fatalf("Snapshot = %v, want %v", state.Snapshot, snap)
	}
	wantEntries(t, state.Entries, all[6:])
	if got := state.Entries[0].Index; got != snap.GetMetadata().GetIndex()+1 {
		t.Errorf("first surviving entry index = %d, want %d", got, snap.GetMetadata().GetIndex()+1)
	}
}

// Snapshots are retained several deep precisely so that a corrupt newest one
// is survivable: the node falls back to the previous good snapshot instead of
// refusing to start.
func TestCorruptNewestSnapshotFallsBackToPrevious(t *testing.T) {
	dir := t.TempDir()

	all := make([]*pb.Entry, 0, 5)
	for i := uint64(1); i <= 5; i++ {
		all = append(all, newTestEntry(1, i, fmt.Sprintf("cmd-%d", i)))
	}

	w, _ := openWAL(t, dir)
	saveWAL(t, w, nil, all)
	older := newTestSnapshot(2, 1)
	newer := newTestSnapshot(4, 1)
	saveSnapshotWAL(t, w, older)
	saveSnapshotWAL(t, w, newer)
	closeWAL(t, w)

	snaps := filesWithSuffix(t, dir, snapshotSuffix)
	if len(snaps) != 2 {
		t.Fatalf("snapshot count = %d, want 2", len(snaps))
	}
	// Snapshot framing is crc32 (4) + length (4) + payload, so byte 8 is the
	// first payload byte.
	flipByteAt(t, snaps[len(snaps)-1], 8)

	_, state := openWAL(t, dir)

	if !proto.Equal(state.Snapshot, older) {
		t.Fatalf("Snapshot = %v, want the previous good snapshot %v", state.Snapshot, older)
	}
	wantEntries(t, state.Entries, all[2:])
}

// Compaction is the whole point of snapshotting: disk usage must actually go
// down, and the log must still replay correctly afterwards.
func TestCompactionDeletesSegments(t *testing.T) {
	const total = 60

	dir := t.TempDir()
	w, _ := openWAL(t, dir)
	// A tiny segment size makes rotation happen every handful of records so
	// compaction has something to delete without writing megabytes.
	w.segmentBytes = 256

	for i := uint64(1); i <= total; i++ {
		saveWAL(t, w, nil, []*pb.Entry{newTestEntry(1, i, fmt.Sprintf("payload-%06d", i))})
	}

	before := len(filesWithSuffix(t, dir, segmentSuffix))
	if before < 4 {
		t.Fatalf("segment count before compaction = %d, want several; segmentBytes override did not take effect", before)
	}

	saveSnapshotWAL(t, w, newTestSnapshot(total, 1))

	after := len(filesWithSuffix(t, dir, segmentSuffix))
	if after >= before {
		t.Fatalf("segment count did not drop: before=%d after=%d", before, after)
	}

	// Entries proposed after the snapshot must join on contiguously.
	tail := []*pb.Entry{
		newTestEntry(1, total+1, "after-snapshot-1"),
		newTestEntry(1, total+2, "after-snapshot-2"),
	}
	saveWAL(t, w, nil, tail)
	closeWAL(t, w)

	_, state := openWAL(t, dir)
	if got := state.Snapshot.GetMetadata().GetIndex(); got != total {
		t.Errorf("snapshot index = %d, want %d", got, total)
	}
	wantEntries(t, state.Entries, tail)
}

// Regression test. Compaction deletes whole segments, so if the HardState were
// written only once it would eventually be deleted along with its segment. A
// node that forgets its term or its vote can vote twice in the same term and
// break the single-leader guarantee, so every new segment must be seeded with
// the current HardState.
func TestHardStateSurvivesCompaction(t *testing.T) {
	const total = 60

	dir := t.TempDir()
	w, _ := openWAL(t, dir)
	w.segmentBytes = 256

	hs := &pb.HardState{Term: 9, Vote: 2, Commit: 1}
	saveWAL(t, w, hs, []*pb.Entry{
		newTestEntry(9, 1, "payload-000001"),
		newTestEntry(9, 2, "payload-000002"),
	})

	// The segments in existence right now are the only ones holding the
	// HardState record we just wrote explicitly.
	original := filesWithSuffix(t, dir, segmentSuffix)
	if len(original) == 0 {
		t.Fatal("no segments after the first Save")
	}

	for i := uint64(3); i <= total; i++ {
		saveWAL(t, w, nil, []*pb.Entry{newTestEntry(9, i, fmt.Sprintf("payload-%06d", i))})
	}

	saveSnapshotWAL(t, w, newTestSnapshot(total, 9))

	for _, path := range original {
		mustNotExist(t, path)
	}
	closeWAL(t, w)

	_, state := openWAL(t, dir)
	if !proto.Equal(state.HardState, hs) {
		t.Fatalf("HardState = %v, want %v after every original segment was compacted away", state.HardState, hs)
	}
}

// Old snapshots are purged down to the retention limit so the directory does
// not grow without bound, but the ones kept must remain readable.
func TestOldSnapshotsArePurgedButRetainedOnesLoad(t *testing.T) {
	dir := t.TempDir()

	all := make([]*pb.Entry, 0, 20)
	for i := uint64(1); i <= 20; i++ {
		all = append(all, newTestEntry(1, i, fmt.Sprintf("cmd-%d", i)))
	}

	w, _ := openWAL(t, dir)
	saveWAL(t, w, nil, all)

	indexes := []uint64{2, 4, 6, 8, 10}
	for _, idx := range indexes {
		saveSnapshotWAL(t, w, newTestSnapshot(idx, 1))
	}
	closeWAL(t, w)

	snaps := filesWithSuffix(t, dir, snapshotSuffix)
	if len(snaps) != snapshotsRetained {
		t.Fatalf("snapshot count = %d, want %d", len(snaps), snapshotsRetained)
	}

	kept := indexes[len(indexes)-snapshotsRetained:]
	for i, idx := range kept {
		want := snapshotName(idx, 1)
		if got := filepath.Base(snaps[i]); got != want {
			t.Errorf("retained snapshot %d = %q, want %q", i, got, want)
		}
		// Every retained file must still parse; retention is worthless if the
		// fallback candidates are unreadable.
		if _, err := readSnapshot(snaps[i]); err != nil {
			t.Errorf("readSnapshot(%q): %v", snaps[i], err)
		}
	}

	_, state := openWAL(t, dir)
	if got := state.Snapshot.GetMetadata().GetIndex(); got != 10 {
		t.Errorf("snapshot index = %d, want 10", got)
	}
	wantEntries(t, state.Entries, all[10:])
}

// Guard rails: the WAL must refuse writes it cannot make durable and refuse
// snapshots that carry no position, since an index-zero snapshot would make
// the log's start ambiguous.
func TestWriteRejections(t *testing.T) {
	t.Run("save after close", func(t *testing.T) {
		w, _ := openWAL(t, t.TempDir())
		closeWAL(t, w)

		if err := w.Save(&pb.HardState{Term: 1}, []*pb.Entry{newTestEntry(1, 1, "x")}); err == nil {
			t.Fatal("Save on a closed WAL returned nil, want an error")
		}
	})

	t.Run("save snapshot after close", func(t *testing.T) {
		w, _ := openWAL(t, t.TempDir())
		closeWAL(t, w)

		if err := w.SaveSnapshot(newTestSnapshot(1, 1)); err == nil {
			t.Fatal("SaveSnapshot on a closed WAL returned nil, want an error")
		}
	})

	t.Run("nil snapshot", func(t *testing.T) {
		w, _ := openWAL(t, t.TempDir())
		if err := w.SaveSnapshot(nil); err == nil {
			t.Fatal("SaveSnapshot(nil) returned nil, want an error")
		}
	})

	t.Run("snapshot without metadata", func(t *testing.T) {
		w, _ := openWAL(t, t.TempDir())
		if err := w.SaveSnapshot(&pb.Snapshot{Data: []byte("orphan")}); err == nil {
			t.Fatal("SaveSnapshot with no metadata returned nil, want an error")
		}
	})

	t.Run("snapshot at index zero", func(t *testing.T) {
		w, _ := openWAL(t, t.TempDir())
		snap := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: 0, Term: 3}, Data: []byte("empty")}
		if err := w.SaveSnapshot(snap); err == nil {
			t.Fatal("SaveSnapshot at index 0 returned nil, want an error")
		}
	})

	t.Run("empty save is a no-op", func(t *testing.T) {
		dir := t.TempDir()
		w, _ := openWAL(t, dir)
		if err := w.Save(nil, nil); err != nil {
			t.Fatalf("Save(nil, nil): %v", err)
		}
		closeWAL(t, w)

		_, state := openWAL(t, dir)
		if state.HardState != nil || len(state.Entries) != 0 {
			t.Errorf("empty Save left state behind: %+v", state)
		}
	})
}
