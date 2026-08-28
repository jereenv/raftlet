package raft

import (
	"strings"
	"testing"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// fixedRand is a Rand that always returns the same value, so election timeouts
// in these tests are exact.
type fixedRand struct{ value int }

func (r fixedRand) IntN(int) int { return r.value }

func recoveryConfig(storage Storage) Config {
	return Config{
		ID:                       1,
		Peers:                    []uint64{1, 2, 3},
		ElectionTick:             10,
		HeartbeatTick:            1,
		Storage:                  storage,
		MaxSizePerMsg:            1 << 20,
		MaxCommittedSizePerReady: 1 << 20,
		PreVote:                  true,
		Rand:                     fixedRand{},
	}
}

// TestRejectsPreVoteAtTermZeroWithoutPanicking is a regression test.
//
// An election message may never carry term zero, so a node that had not yet
// seen any term used to panic while rejecting a PreVote. Rejecting is the
// correct response whenever the requester's log is behind, and a node must
// never be crashable by a message a peer is entitled to send.
func TestRejectsPreVoteAtTermZeroWithoutPanicking(t *testing.T) {
	storage := NewMemoryStorage()
	// A log entry at term 2 with a HardState still at term 0 is not reachable
	// through the driver, but the core must not be crashable by it either.
	if err := storage.Append([]*pb.Entry{{Index: 1, Term: 2}}); err != nil {
		t.Fatalf("append: %v", err)
	}

	// The node's term is forced to zero after construction, since construction
	// itself now rejects that state (see the test below).
	n, err := NewRaftNode(recoveryConfig(NewMemoryStorage()))
	if err != nil {
		t.Fatalf("new node: %v", err)
	}
	n.raftLog.storage = storage
	n.raftLog.unstable.offset = 2

	// A peer with an empty log pre-votes for term 1. Our log is ahead, so the
	// request must be rejected.
	err = n.Step(&pb.Message{
		Type:    pb.MessageType_MESSAGE_TYPE_PRE_VOTE,
		From:    2,
		To:      1,
		Term:    1,
		Index:   0,
		LogTerm: 0,
	})
	if err != nil {
		t.Fatalf("step: %v", err)
	}

	rd := n.Ready()
	if len(rd.Messages) != 1 {
		t.Fatalf("expected exactly one response, got %d", len(rd.Messages))
	}
	resp := rd.Messages[0]
	if resp.Type != pb.MessageType_MESSAGE_TYPE_PRE_VOTE_RESP {
		t.Fatalf("responded with %v, want a pre-vote response", resp.Type)
	}
	if !resp.Reject {
		t.Fatal("granted a pre-vote to a candidate whose log is behind")
	}
	if resp.Term == 0 {
		t.Fatal("response carries term zero, which is not a valid election term")
	}
	if n.term != 0 {
		t.Fatalf("rejecting a pre-vote changed our term to %d; pre-voting must not disturb us", n.term)
	}
}

// TestRejectsCorruptPersistedTerm checks the invariant that makes the case
// above unreachable in practice: a node's term is always at least the term of
// its newest log entry, because the term is persisted before any entry from it
// is accepted.
func TestRejectsCorruptPersistedTerm(t *testing.T) {
	storage := NewMemoryStorage()
	if err := storage.Append([]*pb.Entry{{Index: 1, Term: 5}}); err != nil {
		t.Fatalf("append: %v", err)
	}
	storage.SetHardState(&pb.HardState{Term: 2})

	_, err := NewRaftNode(recoveryConfig(storage))
	if err == nil {
		t.Fatal("expected a node with a term older than its log to be rejected")
	}
	if !strings.Contains(err.Error(), "corrupt state") {
		t.Fatalf("error %q does not identify the state as corrupt", err)
	}
}

// TestAcceptsPersistedTermEqualToLastEntry confirms the validation does not
// reject legitimate state, where the term matches the newest entry exactly.
func TestAcceptsPersistedTermEqualToLastEntry(t *testing.T) {
	storage := NewMemoryStorage()
	if err := storage.Append([]*pb.Entry{{Index: 1, Term: 5}}); err != nil {
		t.Fatalf("append: %v", err)
	}
	storage.SetHardState(&pb.HardState{Term: 5, Vote: 3, Commit: 1})

	n, err := NewRaftNode(recoveryConfig(storage))
	if err != nil {
		t.Fatalf("new node: %v", err)
	}
	st := n.Status()
	if st.Term != 5 || st.Vote != 3 || st.Commit != 1 {
		t.Fatalf("recovered state is term=%d vote=%d commit=%d, want 5/3/1", st.Term, st.Vote, st.Commit)
	}
}
