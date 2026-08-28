package raft

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// StateType is the role a node currently plays.
type StateType uint8

const (
	StateFollower StateType = iota
	// StatePreCandidate is the PreVote phase: the node is asking whether it
	// *would* win an election, without incrementing its term. This stops a
	// node that was partitioned away from disrupting a healthy leader with an
	// inflated term when it rejoins.
	StatePreCandidate
	StateCandidate
	StateLeader
)

func (s StateType) String() string {
	switch s {
	case StateFollower:
		return "follower"
	case StatePreCandidate:
		return "precandidate"
	case StateCandidate:
		return "candidate"
	case StateLeader:
		return "leader"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(s))
	}
}

// None is the sentinel node id meaning "no leader" or "no vote".
const None uint64 = 0

// SoftState is volatile state that does not need to be persisted: it can
// always be recomputed after a restart.
type SoftState struct {
	Lead      uint64
	RaftState StateType
}

func (a SoftState) equal(b SoftState) bool {
	return a.Lead == b.Lead && a.RaftState == b.RaftState
}

// Ready is the batch of work the driver must carry out on the core's behalf.
//
// The driver must process it in exactly this order:
//
//  1. Persist HardState, Snapshot and Entries durably (fsync).
//  2. Apply Snapshot to the state machine, if present.
//  3. Send Messages to their destinations.
//  4. Apply CommittedEntries to the state machine.
//  5. Deliver ReadStates to waiting readers.
//  6. Call Advance with this Ready.
//
// Steps 1 and 3 must not be reordered. Raft's safety argument assumes that a
// vote or an accepted AppendEntries is on disk before the sender is told about
// it; sending first would let a node forget a promise it already made after a
// crash.
type Ready struct {
	// SoftState is non-nil when the leader or role changed.
	*SoftState

	// HardState is non-nil when term, vote or commit changed and must be
	// written to durable storage before any message in this Ready is sent.
	HardState *pb.HardState

	// ReadStates carries completed ReadIndex results, in request order.
	ReadStates []ReadState

	// Entries must be appended to durable storage.
	Entries []*pb.Entry

	// Snapshot, if non-nil, must be persisted and applied to the state machine
	// in place of the log prefix it covers.
	Snapshot *pb.Snapshot

	// CommittedEntries are committed entries ready to be applied.
	CommittedEntries []*pb.Entry

	// Messages must be sent to the peers named in their To field.
	Messages []*pb.Message
}

// containsUpdates reports whether the Ready carries any work at all.
func (rd Ready) containsUpdates() bool {
	return rd.SoftState != nil ||
		rd.HardState != nil ||
		rd.Snapshot != nil ||
		len(rd.Entries) > 0 ||
		len(rd.CommittedEntries) > 0 ||
		len(rd.Messages) > 0 ||
		len(rd.ReadStates) > 0
}

func hardStateEqual(a, b *pb.HardState) bool {
	return a.GetTerm() == b.GetTerm() &&
		a.GetVote() == b.GetVote() &&
		a.GetCommit() == b.GetCommit()
}

func cloneHardState(hs *pb.HardState) *pb.HardState {
	return proto.Clone(hs).(*pb.HardState)
}

// Status is a read-only snapshot of a node's state, for operators and tests.
type Status struct {
	ID        uint64
	Term      uint64
	Vote      uint64
	Lead      uint64
	RaftState StateType
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	Progress  map[uint64]Progress
}
