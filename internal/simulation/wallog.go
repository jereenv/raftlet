package simulation

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/jereenv/raftlet/internal/wal"
	"github.com/jereenv/raftlet/proto/kvpb"
	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// WALLog runs the simulation against the real on-disk write-ahead log.
//
// It is the same interface as MemLog, so the entire chaos suite can be pointed
// at real files. That is the check that the WAL's framing, checksums, replay
// and compaction actually agree with what the Raft core expects, rather than
// only being tested in isolation.
type WALLog struct {
	dir   string
	w     *wal.WAL
	state *wal.State

	// mirror tracks the same data in memory purely so the invariant checker
	// can ask about durable entries without re-reading the directory.
	mirror *MemLog
}

// OpenWALLog opens (and replays) a WAL directory.
func OpenWALLog(dir string) (*WALLog, error) {
	w, state, err := wal.Open(dir)
	if err != nil {
		return nil, err
	}

	l := &WALLog{dir: dir, w: w, state: state, mirror: NewMemLog()}
	if state.Snapshot != nil && state.Snapshot.GetMetadata().GetIndex() > 0 {
		if err := l.mirror.SaveSnapshot(state.Snapshot); err != nil {
			return nil, err
		}
	}
	if err := l.mirror.Save(state.HardState, state.Entries); err != nil {
		return nil, err
	}
	return l, nil
}

// Save implements node.DurableLog.
func (l *WALLog) Save(hs *pb.HardState, ents []*pb.Entry) error {
	if err := l.w.Save(hs, ents); err != nil {
		return err
	}
	return l.mirror.Save(hs, ents)
}

// SaveSnapshot implements node.DurableLog.
func (l *WALLog) SaveSnapshot(snap *pb.Snapshot) error {
	if err := l.w.SaveSnapshot(snap); err != nil {
		return err
	}
	return l.mirror.SaveSnapshot(snap)
}

// Close implements node.DurableLog.
func (l *WALLog) Close() error { return l.w.Close() }

// State returns the state recovered when this log was opened.
func (l *WALLog) State() *wal.State {
	st := &wal.State{Entries: make([]*pb.Entry, len(l.state.Entries))}
	if l.state.HardState != nil {
		st.HardState = proto.Clone(l.state.HardState).(*pb.HardState)
	}
	if l.state.Snapshot != nil {
		st.Snapshot = proto.Clone(l.state.Snapshot).(*pb.Snapshot)
	}
	copy(st.Entries, l.state.Entries)
	return st
}

// EntryAt implements simLog.
func (l *WALLog) EntryAt(index uint64) (*pb.Entry, bool) { return l.mirror.EntryAt(index) }

// SnapshotAt implements simLog.
func (l *WALLog) SnapshotAt() (uint64, uint64) { return l.mirror.SnapshotAt() }

// LastIndex implements simLog.
func (l *WALLog) LastIndex() uint64 { return l.mirror.LastIndex() }

// SetOnSave implements simLog.
func (l *WALLog) SetOnSave(fn func(ents []*pb.Entry)) { l.mirror.SetOnSave(fn) }

// decodeStateForCompare turns a serialized key-value snapshot into a plain map
// so two replicas' states can be compared in a test failure message.
func decodeStateForCompare(data []byte) map[string]string {
	state := &kvpb.State{}
	if err := proto.Unmarshal(data, state); err != nil {
		return map[string]string{"<undecodable>": fmt.Sprint(err)}
	}
	out := make(map[string]string, len(state.Pairs))
	for _, p := range state.Pairs {
		out[p.Key] = string(p.Value)
	}
	return out
}
