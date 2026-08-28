package raft

import (
	"errors"
	"sync"

	"google.golang.org/protobuf/proto"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

var (
	// ErrCompacted is returned when the requested log index is older than the
	// oldest index still retained after log compaction.
	ErrCompacted = errors.New("raft: requested index is unavailable due to compaction")
	// ErrUnavailable is returned when the requested log entries are not yet
	// present in storage.
	ErrUnavailable = errors.New("raft: requested entry at index is unavailable")
	// ErrSnapshotOutOfDate is returned when creating a snapshot at an index
	// that is already covered by an existing snapshot.
	ErrSnapshotOutOfDate = errors.New("raft: requested index is older than the existing snapshot")
	// ErrSnapshotUnavailable is returned by Storage.Snapshot when no snapshot
	// is currently available.
	ErrSnapshotUnavailable = errors.New("raft: snapshot is temporarily unavailable")
)

// Storage is the read view of the durable Raft state that RaftNode depends on.
//
// The Raft core never writes through this interface: it hands the driver the
// entries and snapshots to persist via Ready, and the driver is responsible
// for making them visible here. That split is what keeps the core free of I/O.
type Storage interface {
	// InitialState returns the HardState recorded at startup.
	InitialState() (*pb.HardState, error)
	// Entries returns the entries in [lo, hi), capped so that their total
	// encoded size does not exceed maxSize bytes. At least one entry is
	// returned if lo is available, even when that entry alone exceeds maxSize.
	Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error)
	// Term returns the term of the entry at index i. Valid for the snapshot
	// index and every index above it that has not been truncated.
	Term(i uint64) (uint64, error)
	// FirstIndex returns the first index available in the log. Everything below
	// it has been compacted into a snapshot.
	FirstIndex() (uint64, error)
	// LastIndex returns the highest index in the log.
	LastIndex() (uint64, error)
	// Snapshot returns the most recent snapshot.
	Snapshot() (*pb.Snapshot, error)
}

// MemoryStorage is an in-memory Storage implementation. In production it acts
// as the read cache in front of the write-ahead log: the driver appends to both
// on every Ready, and rebuilds MemoryStorage from the WAL and the latest
// snapshot on restart.
type MemoryStorage struct {
	mu sync.RWMutex

	hardState *pb.HardState
	snapshot  *pb.Snapshot

	// ents[0] is a sentinel that carries the index and term of the last entry
	// covered by the snapshot, so ents[i].Index == ents[0].Index + i. The
	// sentinel is never returned to callers; it exists so that the term of the
	// entry preceding the first real entry is always answerable.
	ents []*pb.Entry
}

var _ Storage = (*MemoryStorage)(nil)

// NewMemoryStorage returns an empty MemoryStorage.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		hardState: &pb.HardState{},
		snapshot:  &pb.Snapshot{Metadata: &pb.SnapshotMetadata{}},
		ents:      []*pb.Entry{{}},
	}
}

// InitialState implements Storage.
func (ms *MemoryStorage) InitialState() (*pb.HardState, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return proto.Clone(ms.hardState).(*pb.HardState), nil
}

// SetHardState records the durable HardState.
func (ms *MemoryStorage) SetHardState(hs *pb.HardState) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.hardState = proto.Clone(hs).(*pb.HardState)
}

// Entries implements Storage.
func (ms *MemoryStorage) Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	offset := ms.ents[0].Index
	if lo <= offset {
		return nil, ErrCompacted
	}
	if hi > ms.lastIndex()+1 {
		return nil, ErrUnavailable
	}
	// Only the sentinel is left: there are no real entries to return.
	if len(ms.ents) == 1 {
		return nil, ErrUnavailable
	}
	return limitSize(ms.ents[lo-offset:hi-offset], maxSize), nil
}

// Term implements Storage.
func (ms *MemoryStorage) Term(i uint64) (uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	offset := ms.ents[0].Index
	if i < offset {
		return 0, ErrCompacted
	}
	if i-offset >= uint64(len(ms.ents)) {
		return 0, ErrUnavailable
	}
	return ms.ents[i-offset].Term, nil
}

// LastIndex implements Storage.
func (ms *MemoryStorage) LastIndex() (uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.lastIndex(), nil
}

func (ms *MemoryStorage) lastIndex() uint64 {
	return ms.ents[0].Index + uint64(len(ms.ents)) - 1
}

// FirstIndex implements Storage.
func (ms *MemoryStorage) FirstIndex() (uint64, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.firstIndex(), nil
}

func (ms *MemoryStorage) firstIndex() uint64 {
	return ms.ents[0].Index + 1
}

// Snapshot implements Storage.
func (ms *MemoryStorage) Snapshot() (*pb.Snapshot, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return proto.Clone(ms.snapshot).(*pb.Snapshot), nil
}

// ApplySnapshot installs a snapshot, discarding any log entries it covers.
func (ms *MemoryStorage) ApplySnapshot(snap *pb.Snapshot) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	if snap.GetMetadata().GetIndex() <= ms.snapshot.GetMetadata().GetIndex() {
		return ErrSnapshotOutOfDate
	}
	ms.snapshot = proto.Clone(snap).(*pb.Snapshot)
	ms.ents = []*pb.Entry{{
		Index: snap.GetMetadata().GetIndex(),
		Term:  snap.GetMetadata().GetTerm(),
	}}
	return nil
}

// CreateSnapshot records a snapshot of the state machine as of index i. The
// caller supplies the serialized state; Compact must be called separately to
// actually release the log entries.
func (ms *MemoryStorage) CreateSnapshot(i uint64, voters []uint64, data []byte) (*pb.Snapshot, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	if i <= ms.snapshot.GetMetadata().GetIndex() {
		return nil, ErrSnapshotOutOfDate
	}
	if i > ms.lastIndex() {
		return nil, ErrUnavailable
	}

	term := ms.ents[i-ms.ents[0].Index].Term
	ms.snapshot = &pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{Index: i, Term: term, Voters: append([]uint64(nil), voters...)},
		Data:     data,
	}
	return proto.Clone(ms.snapshot).(*pb.Snapshot), nil
}

// Compact discards all log entries up to and including compactIndex.
func (ms *MemoryStorage) Compact(compactIndex uint64) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	offset := ms.ents[0].Index
	if compactIndex <= offset {
		return ErrCompacted
	}
	if compactIndex > ms.lastIndex() {
		return ErrUnavailable
	}

	i := compactIndex - offset
	ents := make([]*pb.Entry, 0, uint64(len(ms.ents))-i)
	ents = append(ents, &pb.Entry{Index: ms.ents[i].Index, Term: ms.ents[i].Term})
	ents = append(ents, ms.ents[i+1:]...)
	ms.ents = ents
	return nil
}

// Append adds entries to the log, truncating any existing suffix that
// conflicts with them.
func (ms *MemoryStorage) Append(entries []*pb.Entry) error {
	if len(entries) == 0 {
		return nil
	}

	ms.mu.Lock()
	defer ms.mu.Unlock()

	first := ms.firstIndex()
	last := entries[0].Index + uint64(len(entries)) - 1

	// Everything in entries is already covered by the snapshot.
	if last < first {
		return nil
	}
	// Drop the prefix that the snapshot already covers.
	if first > entries[0].Index {
		entries = entries[first-entries[0].Index:]
	}

	offset := entries[0].Index - ms.ents[0].Index
	switch {
	case uint64(len(ms.ents)) > offset:
		// Truncate the conflicting suffix and append.
		kept := make([]*pb.Entry, 0, offset+uint64(len(entries)))
		kept = append(kept, ms.ents[:offset]...)
		ms.ents = append(kept, entries...)
	case uint64(len(ms.ents)) == offset:
		ms.ents = append(ms.ents, entries...)
	default:
		// A gap would be created, which means the caller skipped entries.
		return errGapInLog
	}
	return nil
}

var errGapInLog = errors.New("raft: append would leave a gap in the log")

// limitSize truncates ents so the total encoded size stays at or below
// maxSize, always keeping at least the first entry.
func limitSize(ents []*pb.Entry, maxSize uint64) []*pb.Entry {
	if len(ents) == 0 {
		return ents
	}
	size := uint64(proto.Size(ents[0]))
	for i := 1; i < len(ents); i++ {
		size += uint64(proto.Size(ents[i]))
		if size > maxSize {
			return ents[:i]
		}
	}
	return ents
}
