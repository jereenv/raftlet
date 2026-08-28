package raft

import (
	"fmt"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// unstable holds log entries (and an incoming snapshot) that the Raft core has
// accepted but the driver has not yet written to durable storage. The core can
// reason about them immediately; once the driver reports them persisted via
// Advance they move into Storage and are dropped from here.
type unstable struct {
	// snapshot is a snapshot received from the leader that has not been
	// persisted yet.
	snapshot *pb.Snapshot
	// entries[i] has index offset+i.
	entries []*pb.Entry
	offset  uint64
}

// maybeFirstIndex returns the first index covered by an unpersisted snapshot.
func (u *unstable) maybeFirstIndex() (uint64, bool) {
	if u.snapshot != nil {
		return u.snapshot.GetMetadata().GetIndex() + 1, true
	}
	return 0, false
}

// maybeLastIndex returns the last index held in memory, from either the
// entries or a pending snapshot.
func (u *unstable) maybeLastIndex() (uint64, bool) {
	if l := len(u.entries); l != 0 {
		return u.offset + uint64(l) - 1, true
	}
	if u.snapshot != nil {
		return u.snapshot.GetMetadata().GetIndex(), true
	}
	return 0, false
}

// maybeTerm returns the term of the entry at index i if it is held here.
func (u *unstable) maybeTerm(i uint64) (uint64, bool) {
	if i < u.offset {
		if u.snapshot != nil && u.snapshot.GetMetadata().GetIndex() == i {
			return u.snapshot.GetMetadata().GetTerm(), true
		}
		return 0, false
	}
	last, ok := u.maybeLastIndex()
	if !ok || i > last {
		return 0, false
	}
	return u.entries[i-u.offset].Term, true
}

// stableTo drops entries up to index i once the driver has persisted them. The
// term is checked so that a stale Advance from a superseded Ready cannot
// discard entries that were since replaced by a new leader's log.
func (u *unstable) stableTo(i, term uint64) {
	gt, ok := u.maybeTerm(i)
	if !ok || gt != term || i < u.offset {
		return
	}
	u.entries = u.entries[i+1-u.offset:]
	u.offset = i + 1
	u.shrink()
}

// stableSnapTo drops the pending snapshot once it has been persisted.
func (u *unstable) stableSnapTo(i uint64) {
	if u.snapshot != nil && u.snapshot.GetMetadata().GetIndex() == i {
		u.snapshot = nil
	}
}

// shrink reallocates the entry slice when repeated truncation has left it
// holding on to a much larger backing array than it needs.
func (u *unstable) shrink() {
	const shrinkRatio = 2
	if len(u.entries) == 0 {
		u.entries = nil
		return
	}
	if cap(u.entries) > len(u.entries)*shrinkRatio {
		entries := make([]*pb.Entry, len(u.entries))
		copy(entries, u.entries)
		u.entries = entries
	}
}

func (u *unstable) restore(s *pb.Snapshot) {
	u.offset = s.GetMetadata().GetIndex() + 1
	u.entries = nil
	u.snapshot = s
}

// truncateAndAppend adds entries, discarding any in-memory entries they
// conflict with.
func (u *unstable) truncateAndAppend(ents []*pb.Entry) {
	if len(ents) == 0 {
		return
	}
	after := ents[0].Index
	switch {
	case after == u.offset+uint64(len(u.entries)):
		u.entries = append(u.entries, ents...)
	case after <= u.offset:
		// The new entries replace everything held in memory.
		u.offset = after
		u.entries = append([]*pb.Entry(nil), ents...)
	default:
		kept := append([]*pb.Entry(nil), u.entries[:after-u.offset]...)
		u.entries = append(kept, ents...)
	}
}

// slice returns the in-memory entries in [lo, hi).
func (u *unstable) slice(lo, hi uint64) []*pb.Entry {
	if lo > hi {
		panic(fmt.Sprintf("raft: invalid unstable slice %d > %d", lo, hi))
	}
	upper := u.offset + uint64(len(u.entries))
	if lo < u.offset || hi > upper {
		panic(fmt.Sprintf("raft: unstable slice [%d,%d) out of bounds [%d,%d)", lo, hi, u.offset, upper))
	}
	return u.entries[lo-u.offset : hi-u.offset]
}

// raftLog is the core's view of the replicated log: a durable prefix in
// Storage, an in-memory suffix in unstable, plus the commit and applied
// watermarks.
type raftLog struct {
	storage  Storage
	unstable unstable

	// committed is the highest index known to be replicated on a quorum.
	committed uint64
	// applied is the highest index handed to the state machine.
	applied uint64

	maxNextEntsSize uint64
}

func newLog(storage Storage, maxNextEntsSize uint64) (*raftLog, error) {
	firstIndex, err := storage.FirstIndex()
	if err != nil {
		return nil, err
	}
	lastIndex, err := storage.LastIndex()
	if err != nil {
		return nil, err
	}
	return &raftLog{
		storage:         storage,
		unstable:        unstable{offset: lastIndex + 1},
		committed:       firstIndex - 1,
		applied:         firstIndex - 1,
		maxNextEntsSize: maxNextEntsSize,
	}, nil
}

func (l *raftLog) String() string {
	return fmt.Sprintf("committed=%d applied=%d unstable.offset=%d len(unstable.entries)=%d",
		l.committed, l.applied, l.unstable.offset, len(l.unstable.entries))
}

// maybeAppend runs the AppendEntries consistency check and, if it passes,
// appends the entries. It returns the index of the last new entry.
func (l *raftLog) maybeAppend(index, logTerm, committed uint64, ents []*pb.Entry) (uint64, bool) {
	if !l.matchTerm(index, logTerm) {
		return 0, false
	}

	lastnewi := index + uint64(len(ents))
	ci := l.findConflict(ents)
	switch {
	case ci == 0:
		// Every entry is already present; nothing to append.
	case ci <= l.committed:
		// A leader must never ask us to overwrite a committed entry. Reaching
		// here means an invariant has been violated somewhere, and continuing
		// would corrupt the log.
		panic(fmt.Sprintf("raft: entry %d conflicts with committed entry %d", ci, l.committed))
	default:
		l.append(ents[ci-(index+1):])
	}
	// A follower's commit index can never exceed the last entry it holds:
	// the leader may be ahead of what it has managed to send us.
	l.commitTo(min(committed, lastnewi))
	return lastnewi, true
}

func (l *raftLog) append(ents []*pb.Entry) uint64 {
	if len(ents) == 0 {
		return l.lastIndex()
	}
	if after := ents[0].Index - 1; after < l.committed {
		panic(fmt.Sprintf("raft: append after %d is out of range, committed is %d", after, l.committed))
	}
	l.unstable.truncateAndAppend(ents)
	return l.lastIndex()
}

// findConflict returns the index of the first entry in ents that conflicts
// with the log (same index, different term) or that extends past its end. It
// returns 0 when every entry already matches.
func (l *raftLog) findConflict(ents []*pb.Entry) uint64 {
	for _, ent := range ents {
		if !l.matchTerm(ent.Index, ent.Term) {
			return ent.Index
		}
	}
	return 0
}

// findConflictByTerm walks back from index to the first entry whose term is at
// most term. The leader uses it to skip an entire term's worth of entries per
// AppendEntries round instead of backing up one index at a time.
func (l *raftLog) findConflictByTerm(index, term uint64) (uint64, uint64) {
	for ; index > 0; index-- {
		ourTerm, err := l.term(index)
		if err != nil {
			// We no longer hold this index, so we cannot search further.
			return index, 0
		}
		if ourTerm <= term {
			return index, ourTerm
		}
	}
	return 0, 0
}

func (l *raftLog) unstableEntries() []*pb.Entry {
	if len(l.unstable.entries) == 0 {
		return nil
	}
	return l.unstable.entries
}

// nextEnts returns the committed entries that have not been applied yet.
func (l *raftLog) nextEnts() []*pb.Entry {
	off := max(l.applied+1, l.firstIndex())
	if l.committed+1 <= off {
		return nil
	}
	ents, err := l.slice(off, l.committed+1, l.maxNextEntsSize)
	if err != nil {
		panic(fmt.Sprintf("raft: unexpected error retrieving unapplied entries: %v", err))
	}
	return ents
}

func (l *raftLog) hasNextEnts() bool {
	off := max(l.applied+1, l.firstIndex())
	return l.committed+1 > off
}

// hasPendingSnapshot reports whether a snapshot is waiting to be persisted and
// applied.
func (l *raftLog) hasPendingSnapshot() bool {
	return l.unstable.snapshot != nil && l.unstable.snapshot.GetMetadata().GetIndex() != 0
}

func (l *raftLog) snapshot() (*pb.Snapshot, error) {
	if l.unstable.snapshot != nil {
		return l.unstable.snapshot, nil
	}
	return l.storage.Snapshot()
}

func (l *raftLog) firstIndex() uint64 {
	if i, ok := l.unstable.maybeFirstIndex(); ok {
		return i
	}
	i, err := l.storage.FirstIndex()
	if err != nil {
		panic(fmt.Sprintf("raft: storage.FirstIndex failed: %v", err))
	}
	return i
}

func (l *raftLog) lastIndex() uint64 {
	if i, ok := l.unstable.maybeLastIndex(); ok {
		return i
	}
	i, err := l.storage.LastIndex()
	if err != nil {
		panic(fmt.Sprintf("raft: storage.LastIndex failed: %v", err))
	}
	return i
}

func (l *raftLog) commitTo(tocommit uint64) {
	if l.committed >= tocommit {
		return
	}
	if l.lastIndex() < tocommit {
		panic(fmt.Sprintf("raft: cannot commit to %d, last index is %d", tocommit, l.lastIndex()))
	}
	l.committed = tocommit
}

func (l *raftLog) appliedTo(i uint64) {
	if i == 0 {
		return
	}
	if l.committed < i || i < l.applied {
		panic(fmt.Sprintf("raft: applied %d out of range [prev applied %d, committed %d]", i, l.applied, l.committed))
	}
	l.applied = i
}

func (l *raftLog) stableTo(i, t uint64) { l.unstable.stableTo(i, t) }

func (l *raftLog) stableSnapTo(i uint64) { l.unstable.stableSnapTo(i) }

func (l *raftLog) lastTerm() uint64 {
	t, err := l.term(l.lastIndex())
	if err != nil {
		panic(fmt.Sprintf("raft: cannot get term of last index: %v", err))
	}
	return t
}

func (l *raftLog) term(i uint64) (uint64, error) {
	// The valid range is [index of the entry before the first, last index].
	dummyIndex := l.firstIndex() - 1
	if i < dummyIndex || i > l.lastIndex() {
		return 0, ErrCompacted
	}
	if t, ok := l.unstable.maybeTerm(i); ok {
		return t, nil
	}
	t, err := l.storage.Term(i)
	if err == nil {
		return t, nil
	}
	if err == ErrCompacted || err == ErrUnavailable {
		return 0, err
	}
	panic(fmt.Sprintf("raft: storage.Term(%d) failed: %v", i, err))
}

func (l *raftLog) entries(i, maxSize uint64) ([]*pb.Entry, error) {
	if i > l.lastIndex() {
		return nil, nil
	}
	return l.slice(i, l.lastIndex()+1, maxSize)
}

// allEntries returns every entry still held in the log. It is intended for
// tests and invariant checks, not the hot path.
func (l *raftLog) allEntries() []*pb.Entry {
	ents, err := l.entries(l.firstIndex(), noLimit)
	if err == ErrCompacted {
		// Compaction raced with the read; retry against the new first index.
		return l.allEntries()
	}
	if err != nil {
		panic(fmt.Sprintf("raft: allEntries failed: %v", err))
	}
	return ents
}

// isUpToDate implements the election restriction from section 5.4.1 of the
// Raft paper: a voter only grants its vote to a candidate whose log is at
// least as up to date as its own.
func (l *raftLog) isUpToDate(lasti, term uint64) bool {
	return term > l.lastTerm() || (term == l.lastTerm() && lasti >= l.lastIndex())
}

func (l *raftLog) matchTerm(i, term uint64) bool {
	t, err := l.term(i)
	if err != nil {
		return false
	}
	return t == term
}

// maybeCommit advances the commit index to maxIndex if that entry belongs to
// the given term. The term check is the safeguard from section 5.4.2: a leader
// may only count replicas to commit entries from its own term.
func (l *raftLog) maybeCommit(maxIndex, term uint64) bool {
	if maxIndex <= l.committed {
		return false
	}
	if t, err := l.term(maxIndex); err != nil || t != term {
		return false
	}
	l.commitTo(maxIndex)
	return true
}

func (l *raftLog) restore(s *pb.Snapshot) {
	l.committed = s.GetMetadata().GetIndex()
	l.unstable.restore(s)
}

// slice returns entries in [lo, hi), reading from storage and from the
// in-memory tail as needed.
func (l *raftLog) slice(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	if err := l.mustCheckOutOfBounds(lo, hi); err != nil {
		return nil, err
	}
	if lo == hi {
		return nil, nil
	}

	var ents []*pb.Entry
	if lo < l.unstable.offset {
		storedHi := min(hi, l.unstable.offset)
		stored, err := l.storage.Entries(lo, storedHi, maxSize)
		if err == ErrCompacted {
			return nil, err
		}
		if err == ErrUnavailable {
			panic(fmt.Sprintf("raft: entries[%d:%d) are unavailable from storage", lo, storedHi))
		}
		if err != nil {
			return nil, err
		}
		// Storage hit the size limit before reaching storedHi, so stop here.
		if uint64(len(stored)) < storedHi-lo {
			return stored, nil
		}
		ents = stored
	}

	if hi > l.unstable.offset {
		unstableEnts := l.unstable.slice(max(lo, l.unstable.offset), hi)
		if len(ents) > 0 {
			combined := make([]*pb.Entry, 0, len(ents)+len(unstableEnts))
			combined = append(combined, ents...)
			ents = append(combined, unstableEnts...)
		} else {
			ents = unstableEnts
		}
	}
	return limitSize(ents, maxSize), nil
}

func (l *raftLog) mustCheckOutOfBounds(lo, hi uint64) error {
	if lo > hi {
		panic(fmt.Sprintf("raft: invalid slice %d > %d", lo, hi))
	}
	if lo < l.firstIndex() {
		return ErrCompacted
	}
	if length := l.lastIndex() + 1 - l.firstIndex(); hi > l.firstIndex()+length {
		panic(fmt.Sprintf("raft: slice[%d,%d) out of bound [%d,%d]", lo, hi, l.firstIndex(), l.lastIndex()))
	}
	return nil
}

// zeroTermOnErrCompacted maps a compacted index to term 0, which callers treat
// as "definitely not the current term".
func (l *raftLog) zeroTermOnErrCompacted(i uint64) uint64 {
	t, err := l.term(i)
	if err == nil {
		return t
	}
	if err == ErrCompacted {
		return 0
	}
	panic(fmt.Sprintf("raft: unexpected error looking up term of %d: %v", i, err))
}

const noLimit = ^uint64(0)
