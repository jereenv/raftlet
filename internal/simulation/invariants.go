package simulation

import (
	"fmt"

	"github.com/jereenv/raftlet/internal/raft"
	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// Violation is a broken safety invariant, with enough context to reproduce it.
type Violation struct {
	Tick      uint64
	Invariant string
	Detail    string
}

func (v Violation) String() string {
	return fmt.Sprintf("tick %d: %s: %s", v.Tick, v.Invariant, v.Detail)
}

// Names of the invariants, matching the terminology in the Raft paper.
const (
	invElectionSafety     = "Election Safety"
	invLogMatching        = "Log Matching"
	invLeaderCompleteness = "Leader Completeness"
	invStateMachineSafety = "State Machine Safety"
	invMonotonicity       = "Monotonicity"
)

// logRecord is what every replica must agree on for a given (index, term).
type logRecord struct {
	data string
	// prevTerm is the term of the entry immediately before this one. Two
	// replicas that hold the same term at the same index must also agree on
	// the entry before it; checking that pairwise for every entry is
	// equivalent to the Log Matching property but costs O(1) per entry.
	prevTerm uint64
	hasPrev  bool
}

type appliedRecord struct {
	term uint64
	data string
	by   uint64
}

// Invariants watches a running cluster and records any violation of Raft's
// safety properties. It is deliberately independent of the implementation: it
// only looks at what replicas persist, what they apply, and what they claim to
// be, so a bug in the core cannot hide a violation from it.
type Invariants struct {
	leaderByTerm map[uint64]uint64
	logIndex     map[uint64]map[uint64]*logRecord
	appliedAt    map[uint64]appliedRecord

	lastApplied map[uint64]uint64
	lastTerm    map[uint64]uint64
	lastCommit  map[uint64]uint64

	violations []Violation
}

// NewInvariants returns a checker with no observations.
func NewInvariants() *Invariants {
	return &Invariants{
		leaderByTerm: make(map[uint64]uint64),
		logIndex:     make(map[uint64]map[uint64]*logRecord),
		appliedAt:    make(map[uint64]appliedRecord),
		lastApplied:  make(map[uint64]uint64),
		lastTerm:     make(map[uint64]uint64),
		lastCommit:   make(map[uint64]uint64),
	}
}

// Violations returns everything observed so far.
func (v *Invariants) Violations() []Violation { return v.violations }

// Err returns a single error describing the first violation, or nil.
func (v *Invariants) Err() error {
	if len(v.violations) == 0 {
		return nil
	}
	return fmt.Errorf("safety invariant violated: %s", v.violations[0])
}

func (v *Invariants) record(tick uint64, invariant, format string, args ...any) {
	v.violations = append(v.violations, Violation{
		Tick:      tick,
		Invariant: invariant,
		Detail:    fmt.Sprintf(format, args...),
	})
}

// ObserveDurable checks entries at the moment they become durable, which is
// the moment the rest of the cluster is allowed to learn about them.
func (v *Invariants) ObserveDurable(tick uint64, nodeID uint64, lg simLog, ents []*pb.Entry) {
	for _, e := range ents {
		prevTerm, hasPrev := prevEntryTerm(lg, e.Index)

		byTerm, ok := v.logIndex[e.Index]
		if !ok {
			byTerm = make(map[uint64]*logRecord)
			v.logIndex[e.Index] = byTerm
		}
		rec, ok := byTerm[e.Term]
		if !ok {
			byTerm[e.Term] = &logRecord{data: string(e.Data), prevTerm: prevTerm, hasPrev: hasPrev}
			continue
		}

		if rec.data != string(e.Data) {
			v.record(tick, invLogMatching,
				"node %d holds a different command at index %d term %d than another replica",
				nodeID, e.Index, e.Term)
			continue
		}
		if hasPrev && rec.hasPrev && rec.prevTerm != prevTerm {
			v.record(tick, invLogMatching,
				"node %d has term %d at index %d, but the entry before it has term %d where another replica has %d",
				nodeID, e.Term, e.Index, prevTerm, rec.prevTerm)
			continue
		}
		if hasPrev && !rec.hasPrev {
			rec.prevTerm = prevTerm
			rec.hasPrev = true
		}
	}
}

// prevEntryTerm returns the term of the entry immediately before index, from
// either the log or the snapshot it was compacted into.
func prevEntryTerm(lg simLog, index uint64) (uint64, bool) {
	if index == 0 {
		return 0, false
	}
	if e, ok := lg.EntryAt(index - 1); ok {
		return e.Term, true
	}
	if snapIndex, snapTerm := lg.SnapshotAt(); snapIndex == index-1 {
		return snapTerm, true
	}
	return 0, false
}

// ObserveStatus checks the properties that are visible from a replica's own
// view of itself.
func (v *Invariants) ObserveStatus(tick uint64, st raft.Status, lg simLog) {
	// A term is a logical clock that only moves forward. Because the term is
	// persisted before it is acted on, this must hold across restarts too.
	if prev, ok := v.lastTerm[st.ID]; ok && st.Term < prev {
		v.record(tick, invMonotonicity,
			"node %d went backwards in term, from %d to %d", st.ID, prev, st.Term)
	}
	v.lastTerm[st.ID] = st.Term

	// The commit index is persisted in HardState before the replica acts on
	// it, so a crash must not lose it either.
	if prev, ok := v.lastCommit[st.ID]; ok && st.Commit < prev {
		v.record(tick, invMonotonicity,
			"node %d went backwards in commit index, from %d to %d", st.ID, prev, st.Commit)
	}
	v.lastCommit[st.ID] = st.Commit

	if st.RaftState != raft.StateLeader {
		return
	}

	if prev, ok := v.leaderByTerm[st.Term]; ok {
		if prev != st.ID {
			v.record(tick, invElectionSafety,
				"nodes %d and %d both claim leadership of term %d", prev, st.ID, st.Term)
		}
		return
	}
	v.leaderByTerm[st.Term] = st.ID
	v.checkLeaderCompleteness(tick, st, lg)
}

// checkLeaderCompleteness verifies that a newly elected leader holds every
// entry that any replica has already applied. An applied entry is by
// definition committed, so this is the Leader Completeness property: if it
// fails, a committed write is about to be silently overwritten.
func (v *Invariants) checkLeaderCompleteness(tick uint64, st raft.Status, lg simLog) {
	snapIndex, _ := lg.SnapshotAt()
	for index, applied := range v.appliedAt {
		if index <= snapIndex {
			// Covered by the leader's snapshot, which was itself built from
			// applied entries.
			continue
		}
		e, ok := lg.EntryAt(index)
		if !ok {
			v.record(tick, invLeaderCompleteness,
				"node %d became leader of term %d without the entry at index %d, which node %d had already applied",
				st.ID, st.Term, index, applied.by)
			return
		}
		if e.Term != applied.term || string(e.Data) != applied.data {
			v.record(tick, invLeaderCompleteness,
				"node %d became leader of term %d holding a different entry at index %d than the one node %d applied",
				st.ID, st.Term, index, applied.by)
			return
		}
	}
}

// ObserveApply checks the strongest of the invariants: no two replicas may
// ever apply different commands at the same log index. If this ever fails, the
// replicated state machines have diverged and the system is broken.
func (v *Invariants) ObserveApply(tick uint64, nodeID uint64, e *pb.Entry) {
	if last, ok := v.lastApplied[nodeID]; ok && e.Index != last+1 {
		v.record(tick, invMonotonicity,
			"node %d applied index %d directly after %d, skipping entries", nodeID, e.Index, last)
	}
	v.lastApplied[nodeID] = e.Index

	prev, ok := v.appliedAt[e.Index]
	if !ok {
		v.appliedAt[e.Index] = appliedRecord{term: e.Term, data: string(e.Data), by: nodeID}
		return
	}
	if prev.term != e.Term || prev.data != string(e.Data) {
		v.record(tick, invStateMachineSafety,
			"nodes %d and %d applied different commands at index %d (terms %d and %d)",
			prev.by, nodeID, e.Index, prev.term, e.Term)
	}
}

// ObserveSnapshotRestore records that a replica jumped forward by installing a
// snapshot, so the apply-contiguity check does not misread the jump as a gap.
func (v *Invariants) ObserveSnapshotRestore(nodeID, index uint64) {
	v.lastApplied[nodeID] = index
}

// ObserveStart records that a replica (re)started with the given applied
// index. A restarted process legitimately re-applies its log from whatever its
// snapshot covered, so apply contiguity is a property of one incarnation, not
// of a node across its whole lifetime.
func (v *Invariants) ObserveStart(nodeID, appliedIndex uint64) {
	v.lastApplied[nodeID] = appliedIndex
}

// AppliedCount returns how many distinct log indexes have been applied
// anywhere, which the tests use to assert that the cluster made progress.
func (v *Invariants) AppliedCount() int { return len(v.appliedAt) }
