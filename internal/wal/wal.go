// Package wal implements the durable write-ahead log and snapshot store that
// backs a Raft node.
//
// Everything Raft must not forget across a crash lives here: the log entries,
// the HardState (term, vote and commit index) and the snapshots that let old
// entries be discarded. The Raft core hands these to the driver through Ready
// and the driver writes them here before acting on them.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

const (
	// segmentSuffix and snapshotSuffix name the two kinds of file in the
	// WAL directory.
	segmentSuffix  = ".wal"
	snapshotSuffix = ".snap"

	// defaultSegmentBytes is the size at which the current segment is closed
	// and a new one started. Segments are the unit of deletion during log
	// compaction, so they must be small enough that compaction actually frees
	// space but large enough that rotation is rare.
	defaultSegmentBytes int64 = 16 << 20

	// maxRecordBytes bounds the length field read from disk, so a corrupt
	// header cannot make us allocate an arbitrary amount of memory.
	maxRecordBytes = 64 << 20

	// snapshotsRetained is how many old snapshot files are kept. Keeping more
	// than one means a corrupt newest snapshot is not fatal.
	snapshotsRetained = 3

	// recordHeaderBytes is crc32 (4) + payload length (4) + record type (1).
	recordHeaderBytes = 9
)

type recordType uint8

const (
	recordEntry     recordType = 1
	recordHardState recordType = 2
)

// crcTable uses the Castagnoli polynomial, which has hardware support on both
// amd64 and arm64.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt reports a record whose checksum did not match. A corrupt record
// at the very end of the log is expected after a crash mid-write and is
// handled by truncation; anywhere else it is a real error.
var ErrCorrupt = errors.New("wal: record checksum mismatch")

// State is what a replay recovered from disk.
type State struct {
	// HardState is the last durable HardState, or nil if none was written.
	HardState *pb.HardState
	// Entries are the log entries that survive after conflicting rewrites and
	// snapshot truncation have been resolved. They are contiguous and start
	// just after Snapshot's index when a snapshot is present.
	Entries []*pb.Entry
	// Snapshot is the newest readable snapshot, or nil.
	Snapshot *pb.Snapshot
}

// segment describes one on-disk log file.
type segment struct {
	seq  uint64
	path string
	// maxIndex is the highest entry index ever written to this segment. It is
	// deliberately not lowered when a conflicting rewrite truncates the log,
	// which makes segment deletion conservative but never premature.
	maxIndex uint64
}

// WAL is an append-only log directory. It is not safe for concurrent use; the
// driver owns it from a single goroutine.
type WAL struct {
	dir string

	segments []segment
	file     *os.File
	size     int64

	segmentBytes int64

	// lastHardState is the most recent HardState written. Every new segment
	// starts with a copy of it, because compaction deletes whole segments and
	// the HardState must never be the thing that gets deleted: a node that
	// forgot its term or its vote could vote twice in one term.
	lastHardState *pb.HardState

	// buf is reused for record framing to keep Save allocation-free.
	buf []byte

	closed bool
}

// Open opens (creating if needed) the WAL directory and replays it.
func Open(dir string) (*WAL, *State, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, nil, fmt.Errorf("wal: create directory: %w", err)
	}

	w := &WAL{dir: dir, segmentBytes: defaultSegmentBytes}

	candidates, err := w.readableSnapshots()
	if err != nil {
		return nil, nil, err
	}

	segs, err := listSegments(dir)
	if err != nil {
		return nil, nil, err
	}

	state := &State{}
	for i := range segs {
		hs, ents, truncateAt, err := replaySegment(segs[i].path)
		if err != nil {
			return nil, nil, err
		}
		if hs != nil {
			state.HardState = hs
		}
		state.Entries = mergeEntries(state.Entries, ents)
		if n := len(ents); n > 0 {
			segs[i].maxIndex = ents[n-1].Index
		}

		if truncateAt >= 0 {
			// A torn write can only be the last thing that happened, so any
			// later segment is impossible; drop the tail and stop.
			if err := truncateFile(segs[i].path, truncateAt); err != nil {
				return nil, nil, err
			}
			for _, extra := range segs[i+1:] {
				if err := os.Remove(extra.path); err != nil {
					return nil, nil, fmt.Errorf("wal: remove segment after torn write: %w", err)
				}
			}
			segs = segs[:i+1]
			break
		}
	}

	// Pick the newest snapshot that the surviving log actually joins up with.
	// If the newest one is corrupt we fall back to an older one, but only if
	// the entries after it are still on disk: recovering from a snapshot with
	// a hole between it and the log would silently lose committed writes.
	snap, entries, err := selectSnapshot(candidates, state.Entries)
	if err != nil {
		return nil, nil, err
	}
	state.Snapshot = snap
	state.Entries = entries

	w.segments = segs
	w.lastHardState = state.HardState
	if err := w.openTail(); err != nil {
		return nil, nil, err
	}
	return w, state, nil
}

// openTail opens the newest segment for appending, creating the first one if
// the directory is empty.
func (w *WAL) openTail() error {
	if len(w.segments) == 0 {
		return w.rotate()
	}
	last := w.segments[len(w.segments)-1]
	f, err := os.OpenFile(last.path, os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return fmt.Errorf("wal: open segment for append: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return fmt.Errorf("wal: stat segment: %w", err)
	}
	w.file = f
	w.size = info.Size()
	return nil
}

// rotate closes the current segment and starts a new one.
func (w *WAL) rotate() error {
	if w.file != nil {
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("wal: sync before rotate: %w", err)
		}
		if err := w.file.Close(); err != nil {
			return fmt.Errorf("wal: close before rotate: %w", err)
		}
		w.file = nil
	}

	var seq uint64 = 1
	if n := len(w.segments); n > 0 {
		seq = w.segments[n-1].seq + 1
	}
	path := filepath.Join(w.dir, segmentName(seq))
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return fmt.Errorf("wal: create segment: %w", err)
	}
	if err := syncDir(w.dir); err != nil {
		f.Close()
		return err
	}

	w.segments = append(w.segments, segment{seq: seq, path: path})
	w.file = f
	w.size = 0

	// Seed the new segment with the current HardState so that it survives the
	// deletion of every older segment during compaction.
	if w.lastHardState != nil {
		if err := w.writeRecord(recordHardState, w.lastHardState); err != nil {
			return err
		}
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("wal: sync new segment: %w", err)
		}
	}
	return nil
}

// Save appends a HardState (when it changed) and entries, then fsyncs. It
// returns only after the data is durable, which is what lets the driver send
// the corresponding messages safely.
func (w *WAL) Save(hs *pb.HardState, ents []*pb.Entry) error {
	if w.closed {
		return errors.New("wal: closed")
	}
	if hs == nil && len(ents) == 0 {
		return nil
	}

	if w.size >= w.segmentBytes {
		if err := w.rotate(); err != nil {
			return err
		}
	}

	if hs != nil {
		if err := w.writeRecord(recordHardState, hs); err != nil {
			return err
		}
		w.lastHardState = proto.Clone(hs).(*pb.HardState)
	}
	for _, e := range ents {
		if err := w.writeRecord(recordEntry, e); err != nil {
			return err
		}
		if e.Index > w.segments[len(w.segments)-1].maxIndex {
			w.segments[len(w.segments)-1].maxIndex = e.Index
		}
	}

	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("wal: sync: %w", err)
	}
	return nil
}

func (w *WAL) writeRecord(t recordType, m proto.Message) error {
	payload, err := proto.Marshal(m)
	if err != nil {
		return fmt.Errorf("wal: marshal record: %w", err)
	}
	if len(payload) > maxRecordBytes {
		return fmt.Errorf("wal: record of %d bytes exceeds the %d byte limit", len(payload), maxRecordBytes)
	}

	need := recordHeaderBytes + len(payload)
	if cap(w.buf) < need {
		w.buf = make([]byte, need)
	}
	buf := w.buf[:need]

	buf[8] = byte(t)
	copy(buf[recordHeaderBytes:], payload)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(payload)))
	// The checksum covers the type and the payload, so a record whose header
	// survived but whose body was torn is still detected.
	binary.LittleEndian.PutUint32(buf[0:4], crc32.Checksum(buf[8:], crcTable))

	if _, err := w.file.Write(buf); err != nil {
		return fmt.Errorf("wal: write record: %w", err)
	}
	w.size += int64(need)
	return nil
}

// SaveSnapshot writes a snapshot durably and then releases every log segment
// the snapshot has made redundant.
func (w *WAL) SaveSnapshot(snap *pb.Snapshot) error {
	if w.closed {
		return errors.New("wal: closed")
	}
	if snap == nil || snap.GetMetadata().GetIndex() == 0 {
		return errors.New("wal: refusing to save an empty snapshot")
	}

	payload, err := proto.Marshal(snap)
	if err != nil {
		return fmt.Errorf("wal: marshal snapshot: %w", err)
	}

	buf := make([]byte, 8+len(payload))
	copy(buf[8:], payload)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[0:4], crc32.Checksum(buf[8:], crcTable))

	name := snapshotName(snap.GetMetadata().GetIndex(), snap.GetMetadata().GetTerm())
	final := filepath.Join(w.dir, name)
	tmp := final + ".tmp"

	// Write to a temporary file and rename, so a crash can never leave a
	// half-written file that looks like a valid snapshot.
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		return fmt.Errorf("wal: create snapshot: %w", err)
	}
	if _, err := f.Write(buf); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("wal: write snapshot: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("wal: sync snapshot: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("wal: close snapshot: %w", err)
	}
	if err := os.Rename(tmp, final); err != nil {
		return fmt.Errorf("wal: rename snapshot: %w", err)
	}
	if err := syncDir(w.dir); err != nil {
		return err
	}

	// Start a fresh segment so that the segment holding entries around the
	// snapshot index stops growing and older ones become deletable.
	if err := w.rotate(); err != nil {
		return err
	}

	// Release the log only up to the OLDEST snapshot we still keep, not the
	// newest. Keeping several snapshots is pointless if compaction has already
	// deleted the entries that would have to follow the older ones: falling
	// back to one after a corrupt newest snapshot would then leave a hole in
	// the log. The cost is holding on to a few snapshot intervals of log.
	oldestRetained, err := w.purgeSnapshots()
	if err != nil {
		return err
	}
	return w.releaseSegments(oldestRetained)
}

// releaseSegments deletes segments whose entries are all covered by a snapshot
// at snapIndex. The newest segment is always kept because it is the one being
// appended to.
func (w *WAL) releaseSegments(snapIndex uint64) error {
	keepFrom := 0
	for i := 0; i < len(w.segments)-1; i++ {
		if w.segments[i].maxIndex > snapIndex {
			break
		}
		if err := os.Remove(w.segments[i].path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("wal: remove obsolete segment: %w", err)
		}
		keepFrom = i + 1
	}
	if keepFrom > 0 {
		w.segments = append([]segment(nil), w.segments[keepFrom:]...)
		return syncDir(w.dir)
	}
	return nil
}

// purgeSnapshots deletes all but the most recent snapshotsRetained snapshots
// and returns the index of the oldest one still on disk.
func (w *WAL) purgeSnapshots() (uint64, error) {
	names, err := listSnapshots(w.dir)
	if err != nil {
		return 0, err
	}
	if len(names) == 0 {
		return 0, nil
	}

	if len(names) > snapshotsRetained {
		for _, name := range names[:len(names)-snapshotsRetained] {
			if err := os.Remove(filepath.Join(w.dir, name)); err != nil && !os.IsNotExist(err) {
				return 0, fmt.Errorf("wal: remove old snapshot: %w", err)
			}
		}
		names = names[len(names)-snapshotsRetained:]
		if err := syncDir(w.dir); err != nil {
			return 0, err
		}
	}
	return snapshotIndexFromName(names[0])
}

// snapshotIndexFromName extracts the log index encoded in a snapshot filename.
func snapshotIndexFromName(name string) (uint64, error) {
	base := strings.TrimSuffix(name, snapshotSuffix)
	sep := strings.IndexByte(base, '-')
	if sep < 0 {
		return 0, fmt.Errorf("wal: malformed snapshot name %q", name)
	}
	index, err := strconv.ParseUint(base[:sep], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("wal: malformed snapshot name %q: %w", name, err)
	}
	return index, nil
}

// readableSnapshots returns every retained snapshot that passes its checksum,
// newest first. A snapshot that fails its checksum is skipped rather than
// being fatal, which is the reason more than one is kept.
func (w *WAL) readableSnapshots() ([]*pb.Snapshot, error) {
	names, err := listSnapshots(w.dir)
	if err != nil {
		return nil, err
	}

	var out []*pb.Snapshot
	for i := len(names) - 1; i >= 0; i-- {
		snap, err := readSnapshot(filepath.Join(w.dir, names[i]))
		if err == nil {
			out = append(out, snap)
			continue
		}
		if !errors.Is(err, ErrCorrupt) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, err
		}
	}
	return out, nil
}

// selectSnapshot chooses which snapshot to recover from.
//
// Candidates are ordered newest first. A candidate is usable only if the
// entries that survive on disk continue directly from it; anything else would
// leave a hole in the log. Segments are only released once the oldest retained
// snapshot covers them, so in practice every retained snapshot is usable and
// the fallback path is genuinely available rather than theoretical.
func selectSnapshot(candidates []*pb.Snapshot, entries []*pb.Entry) (*pb.Snapshot, []*pb.Entry, error) {
	for _, snap := range candidates {
		index := snap.GetMetadata().GetIndex()
		remaining := dropUpTo(entries, index)
		if len(remaining) == 0 || remaining[0].Index == index+1 {
			return snap, remaining, nil
		}
	}

	if len(candidates) > 0 {
		return nil, nil, fmt.Errorf(
			"wal: no usable snapshot: the newest of %d readable snapshots ends at index %d "+
				"but the surviving log starts at index %d, which would leave a hole",
			len(candidates), candidates[0].GetMetadata().GetIndex(), entries[0].Index)
	}
	// With no snapshot at all, the log must start at the very beginning.
	if len(entries) > 0 && entries[0].Index != 1 {
		return nil, nil, fmt.Errorf(
			"wal: log starts at index %d with no snapshot to cover the entries before it",
			entries[0].Index)
	}
	return nil, entries, nil
}

// Close flushes and closes the WAL.
func (w *WAL) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if w.file == nil {
		return nil
	}
	if err := w.file.Sync(); err != nil {
		w.file.Close()
		return fmt.Errorf("wal: sync on close: %w", err)
	}
	return w.file.Close()
}

func readSnapshot(path string) (*pb.Snapshot, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("wal: read snapshot: %w", err)
	}
	if len(data) < 8 {
		return nil, io.ErrUnexpectedEOF
	}
	sum := binary.LittleEndian.Uint32(data[0:4])
	length := binary.LittleEndian.Uint32(data[4:8])
	if uint64(len(data)-8) != uint64(length) {
		return nil, io.ErrUnexpectedEOF
	}
	if crc32.Checksum(data[8:], crcTable) != sum {
		return nil, ErrCorrupt
	}
	snap := &pb.Snapshot{}
	if err := proto.Unmarshal(data[8:], snap); err != nil {
		return nil, fmt.Errorf("wal: unmarshal snapshot: %w", err)
	}
	return snap, nil
}

// replaySegment reads one segment. truncateAt is the offset of the first
// unreadable byte when the segment ends in a torn write, or -1 when the whole
// segment was readable.
func replaySegment(path string) (hs *pb.HardState, ents []*pb.Entry, truncateAt int64, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, -1, fmt.Errorf("wal: read segment: %w", err)
	}

	var off int64
	for off < int64(len(data)) {
		rest := data[off:]
		if len(rest) < recordHeaderBytes {
			return hs, ents, off, nil
		}
		sum := binary.LittleEndian.Uint32(rest[0:4])
		length := binary.LittleEndian.Uint32(rest[4:8])
		if length > maxRecordBytes {
			return hs, ents, off, nil
		}
		end := recordHeaderBytes + int(length)
		if len(rest) < end {
			return hs, ents, off, nil
		}
		if crc32.Checksum(rest[8:end], crcTable) != sum {
			return hs, ents, off, nil
		}

		payload := rest[recordHeaderBytes:end]
		switch recordType(rest[8]) {
		case recordHardState:
			decoded := &pb.HardState{}
			if err := proto.Unmarshal(payload, decoded); err != nil {
				return nil, nil, -1, fmt.Errorf("wal: unmarshal hard state: %w", err)
			}
			hs = decoded
		case recordEntry:
			decoded := &pb.Entry{}
			if err := proto.Unmarshal(payload, decoded); err != nil {
				return nil, nil, -1, fmt.Errorf("wal: unmarshal entry: %w", err)
			}
			ents = appendEntry(ents, decoded)
		default:
			return nil, nil, -1, fmt.Errorf("wal: unknown record type %d in %s", rest[8], path)
		}
		off += int64(end)
	}
	return hs, ents, -1, nil
}

// appendEntry adds e, discarding any previously replayed entries it overwrites.
// Raft rewrites conflicting suffixes, so the same index legitimately appears
// more than once in the log and the later occurrence always wins.
func appendEntry(ents []*pb.Entry, e *pb.Entry) []*pb.Entry {
	if n := len(ents); n > 0 && e.Index <= ents[n-1].Index {
		if e.Index <= ents[0].Index {
			ents = ents[:0]
		} else {
			ents = ents[:e.Index-ents[0].Index]
		}
	}
	return append(ents, e)
}

// mergeEntries joins entries replayed from consecutive segments, applying the
// same overwrite rule across the segment boundary.
func mergeEntries(dst, src []*pb.Entry) []*pb.Entry {
	for _, e := range src {
		dst = appendEntry(dst, e)
	}
	return dst
}

func dropUpTo(ents []*pb.Entry, index uint64) []*pb.Entry {
	i := 0
	for i < len(ents) && ents[i].Index <= index {
		i++
	}
	return ents[i:]
}

func truncateFile(path string, size int64) error {
	if err := os.Truncate(path, size); err != nil {
		return fmt.Errorf("wal: truncate torn segment: %w", err)
	}
	return syncDir(filepath.Dir(path))
}

// syncDir fsyncs a directory so that file creations, renames and deletions
// within it are themselves durable.
func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("wal: open directory for sync: %w", err)
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("wal: sync directory: %w", err)
	}
	return nil
}

func segmentName(seq uint64) string {
	return fmt.Sprintf("%016d%s", seq, segmentSuffix)
}

func snapshotName(index, term uint64) string {
	return fmt.Sprintf("%016d-%016d%s", index, term, snapshotSuffix)
}

func listSegments(dir string) ([]segment, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("wal: read directory: %w", err)
	}
	var segs []segment
	for _, de := range entries {
		name := de.Name()
		if de.IsDir() || !strings.HasSuffix(name, segmentSuffix) {
			continue
		}
		seq, err := strconv.ParseUint(strings.TrimSuffix(name, segmentSuffix), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("wal: unexpected file %q in log directory", name)
		}
		segs = append(segs, segment{seq: seq, path: filepath.Join(dir, name)})
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].seq < segs[j].seq })
	return segs, nil
}

// listSnapshots returns snapshot file names ordered oldest to newest.
func listSnapshots(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("wal: read directory: %w", err)
	}
	var names []string
	for _, de := range entries {
		name := de.Name()
		if de.IsDir() || !strings.HasSuffix(name, snapshotSuffix) {
			continue
		}
		names = append(names, name)
	}
	// The names encode index then term as fixed-width numbers, so lexical
	// order is numeric order.
	sort.Strings(names)
	return names, nil
}
