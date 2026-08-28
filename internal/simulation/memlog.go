package simulation

import (
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/jereenv/raftlet/internal/wal"
	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// MemLog is an in-memory stand-in for the on-disk write-ahead log.
//
// It exists so that the simulator can crash and restart a replica thousands of
// times per test without touching a filesystem. Crucially it behaves like a
// disk and not like memory: a simulated crash throws away the replica's Raft
// core, state machine and in-flight requests, but everything that reached
// MemLog survives, exactly as an fsync'd file would. Anything the replica
// "remembers" after a restart therefore had to have been persisted first,
// which is what makes crash-recovery bugs visible.
//
// The real WAL is exercised separately by the tests in internal/wal, and by
// TestClusterSurvivesRestartWithRealWAL.
type MemLog struct {
	hardState *pb.HardState
	entries   []*pb.Entry
	snapshot  *pb.Snapshot

	// onSave lets the invariant checker inspect every entry at the moment it
	// becomes durable, which is the point at which the rest of the cluster is
	// allowed to learn about it.
	onSave func(ents []*pb.Entry)
}

var _ = (interface {
	Save(*pb.HardState, []*pb.Entry) error
	SaveSnapshot(*pb.Snapshot) error
	Close() error
})((*MemLog)(nil))

// NewMemLog returns an empty durable log.
func NewMemLog() *MemLog { return &MemLog{} }

// Save records a HardState and entries, deep-copying them so that later
// mutation by the caller cannot retroactively change what was "written".
func (m *MemLog) Save(hs *pb.HardState, ents []*pb.Entry) error {
	if hs != nil {
		if m.hardState != nil && hs.Term < m.hardState.Term {
			// Raft terms only ever increase; going backwards would mean the
			// core forgot a promise it had already made durable.
			return errors.New("simulation: hard state term went backwards")
		}
		m.hardState = proto.Clone(hs).(*pb.HardState)
	}
	for _, e := range ents {
		m.entries = appendDurableEntry(m.entries, proto.Clone(e).(*pb.Entry))
	}
	if m.onSave != nil && len(ents) > 0 {
		m.onSave(ents)
	}
	return nil
}

// SaveSnapshot records a snapshot and discards the log prefix it covers.
func (m *MemLog) SaveSnapshot(snap *pb.Snapshot) error {
	if snap == nil || snap.GetMetadata().GetIndex() == 0 {
		return errors.New("simulation: refusing to save an empty snapshot")
	}
	if m.snapshot != nil && snap.GetMetadata().GetIndex() < m.snapshot.GetMetadata().GetIndex() {
		return nil
	}
	m.snapshot = proto.Clone(snap).(*pb.Snapshot)

	index := snap.GetMetadata().GetIndex()
	kept := m.entries[:0]
	for _, e := range m.entries {
		if e.Index > index {
			kept = append(kept, e)
		}
	}
	m.entries = kept
	return nil
}

// Close is a no-op: a crash does not erase a disk.
func (m *MemLog) Close() error { return nil }

// State returns the durable state a restarting replica would recover.
func (m *MemLog) State() *wal.State {
	st := &wal.State{}
	if m.hardState != nil {
		st.HardState = proto.Clone(m.hardState).(*pb.HardState)
	}
	if m.snapshot != nil {
		st.Snapshot = proto.Clone(m.snapshot).(*pb.Snapshot)
	}
	st.Entries = make([]*pb.Entry, len(m.entries))
	for i, e := range m.entries {
		st.Entries[i] = proto.Clone(e).(*pb.Entry)
	}
	return st
}

// EntryAt returns the durable entry at the given index, if it is still
// retained.
func (m *MemLog) EntryAt(index uint64) (*pb.Entry, bool) {
	if len(m.entries) == 0 || index < m.entries[0].Index {
		return nil, false
	}
	offset := index - m.entries[0].Index
	if offset >= uint64(len(m.entries)) {
		return nil, false
	}
	return m.entries[offset], true
}

// SnapshotAt returns the index and term of the durable snapshot, or (0, 0).
func (m *MemLog) SnapshotAt() (uint64, uint64) {
	return m.snapshot.GetMetadata().GetIndex(), m.snapshot.GetMetadata().GetTerm()
}

// LastIndex returns the highest durable entry index.
func (m *MemLog) LastIndex() uint64 {
	if n := len(m.entries); n > 0 {
		return m.entries[n-1].Index
	}
	return m.snapshot.GetMetadata().GetIndex()
}

// SetOnSave installs a callback invoked with every batch of entries at the
// moment they become durable.
func (m *MemLog) SetOnSave(fn func(ents []*pb.Entry)) { m.onSave = fn }

// appendDurableEntry mirrors the real WAL's replay rule: Raft rewrites
// conflicting suffixes, so an entry at an index we already hold replaces it
// and everything after it.
func appendDurableEntry(ents []*pb.Entry, e *pb.Entry) []*pb.Entry {
	if n := len(ents); n > 0 && e.Index <= ents[n-1].Index {
		if e.Index <= ents[0].Index {
			ents = ents[:0]
		} else {
			ents = ents[:e.Index-ents[0].Index]
		}
	}
	return append(ents, e)
}
