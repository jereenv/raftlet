package raft

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

// The core is a pure state machine, so every test here drives it by hand:
// Tick for logical time, Step for incoming RPCs, Ready/Advance for the driver
// contract. Nothing touches the clock, the network or the global rand, which is
// what makes the exact tick counts and message sequences below assertable.

const (
	testElectionTick  = 10
	testHeartbeatTick = 1
	// testRandJitter is what the injected Rand always returns, so the
	// randomized election timeout is exactly testElectionTimeout ticks.
	testRandJitter      = 3
	testElectionTimeout = testElectionTick + testRandJitter
	testMaxSize         = 1 << 20
)

// testRand is a constant Rand. Election timeout jitter is the only randomness
// in the core; pinning it turns "eventually times out" into an exact tick count.
type testRand struct{ n int }

func (r testRand) IntN(int) int { return r.n }

var _ Rand = testRand{}

func testWithStorage(ms *MemoryStorage) func(*Config) {
	return func(c *Config) { c.Storage = ms }
}

// testNewNode builds a node with deterministic timing. Callers override any
// field through opts.
func testNewNode(t *testing.T, id uint64, peers []uint64, opts ...func(*Config)) *RaftNode {
	t.Helper()

	cfg := Config{
		ID:                       id,
		Peers:                    peers,
		ElectionTick:             testElectionTick,
		HeartbeatTick:            testHeartbeatTick,
		Storage:                  NewMemoryStorage(),
		MaxSizePerMsg:            testMaxSize,
		MaxCommittedSizePerReady: testMaxSize,
		Rand:                     testRand{n: testRandJitter},
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	n, err := NewRaftNode(cfg)
	if err != nil {
		t.Fatalf("NewRaftNode(%d): %v", id, err)
	}
	return n
}

// testStorage builds a MemoryStorage that looks like it survived a restart:
// a durable HardState plus a log prefix.
func testStorage(t *testing.T, hs *pb.HardState, ents ...*pb.Entry) *MemoryStorage {
	t.Helper()

	ms := NewMemoryStorage()
	if len(ents) > 0 {
		if err := ms.Append(ents); err != nil {
			t.Fatalf("MemoryStorage.Append: %v", err)
		}
	}
	if hs != nil {
		ms.SetHardState(hs)
	}
	return ms
}

// testDrainReady performs the driver's side of the Ready contract: persist,
// then acknowledge. Tests that inspect outbound messages must drain, because
// Ready is what hands them over and clears the core's buffer.
func testDrainReady(t *testing.T, n *RaftNode, storage *MemoryStorage) Ready {
	t.Helper()

	rd := n.Ready()
	if rd.Snapshot != nil {
		if err := storage.ApplySnapshot(rd.Snapshot); err != nil {
			t.Fatalf("ApplySnapshot(%d): %v", rd.Snapshot.GetMetadata().GetIndex(), err)
		}
	}
	if len(rd.Entries) > 0 {
		if err := storage.Append(rd.Entries); err != nil {
			t.Fatalf("Append(%s): %v", testEntryDigest(rd.Entries), err)
		}
	}
	if rd.HardState != nil {
		storage.SetHardState(rd.HardState)
	}
	n.Advance(rd)
	return rd
}

func testMessagesOfType(rd Ready, typ pb.MessageType) []*pb.Message {
	var out []*pb.Message
	for _, m := range rd.Messages {
		if m.Type == typ {
			out = append(out, m)
		}
	}
	return out
}

func testStep(t *testing.T, n *RaftNode, m *pb.Message) {
	t.Helper()

	if m.To == None {
		m.To = n.id
	}
	if err := n.Step(m); err != nil {
		t.Fatalf("Step(%v from %d): %v", m.Type, m.From, err)
	}
}

// testBecomeLeader campaigns and feeds enough granted votes to win.
func testBecomeLeader(t *testing.T, n *RaftNode, granters ...uint64) {
	t.Helper()

	n.Campaign()
	for _, id := range granters {
		if n.state == StateLeader {
			break
		}
		testStep(t, n, &pb.Message{
			From: id,
			Term: n.term,
			Type: pb.MessageType_MESSAGE_TYPE_VOTE_RESP,
		})
	}
	if n.state != StateLeader {
		t.Fatalf("node %d: state = %v, want leader", n.id, n.state)
	}
}

func testEntry(index, term uint64, data ...byte) *pb.Entry {
	e := &pb.Entry{Index: index, Term: term, Type: pb.EntryType_ENTRY_TYPE_NORMAL}
	if len(data) > 0 {
		e.Data = data
	}
	return e
}

// testEntryDigest renders entries as "index/term" pairs, which is what almost
// every log assertion actually cares about.
func testEntryDigest(ents []*pb.Entry) string {
	parts := make([]string, 0, len(ents))
	for _, e := range ents {
		parts = append(parts, fmt.Sprintf("%d/%d", e.GetIndex(), e.GetTerm()))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

func testMustPanic(t *testing.T, what string, fn func()) {
	t.Helper()

	defer func() {
		if recover() == nil {
			t.Errorf("%s: expected a panic, got none", what)
		}
	}()
	fn()
}

func TestNewRaftNodeStartsAsFollower(t *testing.T) {
	// A node that has never seen a leader or a vote must come up passive:
	// starting out as a candidate would trigger an election on every restart.
	n := testNewNode(t, 1, []uint64{1, 2, 3})

	st := n.Status()
	if st.RaftState != StateFollower {
		t.Errorf("RaftState = %v, want follower", st.RaftState)
	}
	if st.Term != 0 {
		t.Errorf("Term = %d, want 0", st.Term)
	}
	if st.Lead != None {
		t.Errorf("Lead = %d, want none", st.Lead)
	}
	if st.Vote != None {
		t.Errorf("Vote = %d, want none", st.Vote)
	}
	if st.Commit != 0 || st.LastIndex != 0 {
		t.Errorf("Commit/LastIndex = %d/%d, want 0/0", st.Commit, st.LastIndex)
	}
	if n.HasReady() {
		t.Error("HasReady = true on a freshly created node, want false")
	}
}

func TestTickElection(t *testing.T) {
	// The election timeout is ElectionTick plus jitter in [0, ElectionTick).
	// With the jitter pinned, the campaign must happen on exactly this tick:
	// earlier would mean a healthy leader gets deposed by an impatient
	// follower, later means the cluster stalls longer than configured.
	n := testNewNode(t, 1, []uint64{1, 2, 3})

	for i := 1; i < testElectionTimeout; i++ {
		n.Tick()
		if n.state != StateFollower {
			t.Fatalf("tick %d: state = %v, want follower until tick %d",
				i, n.state, testElectionTimeout)
		}
		if n.term != 0 {
			t.Fatalf("tick %d: term = %d, want 0", i, n.term)
		}
	}

	n.Tick()
	if n.state != StateCandidate {
		t.Fatalf("tick %d: state = %v, want candidate", testElectionTimeout, n.state)
	}
	if n.term != 1 {
		t.Errorf("term = %d, want 1 after campaigning", n.term)
	}
}

func TestCampaignSendsVoteRequests(t *testing.T) {
	// Section 5.2: a candidate increments its term, votes for itself, and asks
	// every other peer for a vote, advertising its last log entry so voters can
	// apply the election restriction.
	ms := testStorage(t, &pb.HardState{Term: 4}, testEntry(1, 2), testEntry(2, 4))
	n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms))

	n.Campaign()

	if n.state != StateCandidate {
		t.Fatalf("state = %v, want candidate", n.state)
	}
	if n.term != 5 {
		t.Errorf("term = %d, want 5 (one above the persisted term)", n.term)
	}
	if n.vote != 1 {
		t.Errorf("vote = %d, want 1 (self)", n.vote)
	}

	rd := testDrainReady(t, n, ms)
	votes := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_VOTE)
	if len(votes) != 2 {
		t.Fatalf("sent %d VOTE messages, want one per peer (2)", len(votes))
	}
	seen := map[uint64]bool{}
	for _, m := range votes {
		seen[m.To] = true
		if m.From != 1 {
			t.Errorf("VOTE.From = %d, want 1", m.From)
		}
		if m.Term != 5 {
			t.Errorf("VOTE.Term = %d, want 5", m.Term)
		}
		if m.Index != 2 || m.LogTerm != 4 {
			t.Errorf("VOTE (Index,LogTerm) = (%d,%d), want (2,4)", m.Index, m.LogTerm)
		}
	}
	if !seen[2] || !seen[3] {
		t.Errorf("VOTE recipients = %v, want peers 2 and 3", seen)
	}
	if rd.HardState == nil || rd.HardState.GetTerm() != 5 || rd.HardState.GetVote() != 1 {
		t.Errorf("HardState = %v, want term 5 vote 1 persisted before the votes go out", rd.HardState)
	}
}

func TestElectionWon(t *testing.T) {
	// Winning must produce a no-op entry from the new term. Until an entry of
	// its own term commits, a leader cannot tell which inherited entries are
	// committed (figure 8), so it appends one immediately.
	ms := NewMemoryStorage()
	n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms))

	n.Campaign()
	testDrainReady(t, n, ms)

	testStep(t, n, &pb.Message{From: 2, Term: 1, Type: pb.MessageType_MESSAGE_TYPE_VOTE_RESP})

	if n.state != StateLeader {
		t.Fatalf("state = %v, want leader after a quorum of grants", n.state)
	}
	if n.lead != 1 {
		t.Errorf("lead = %d, want 1 (itself)", n.lead)
	}

	rd := testDrainReady(t, n, ms)
	if got := len(rd.Entries); got != 1 {
		t.Fatalf("appended %d entries %s, want exactly one no-op", got, testEntryDigest(rd.Entries))
	}
	noop := rd.Entries[0]
	if noop.Type != pb.EntryType_ENTRY_TYPE_NOOP {
		t.Errorf("entry type = %v, want NOOP", noop.Type)
	}
	if noop.Index != 1 || noop.Term != 1 {
		t.Errorf("no-op at %d/%d, want 1/1", noop.Index, noop.Term)
	}

	appends := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND)
	if len(appends) != 2 {
		t.Fatalf("sent %d APPEND messages, want one per follower (2)", len(appends))
	}
	for _, m := range appends {
		if m.Index != 0 || m.LogTerm != 0 {
			t.Errorf("APPEND to %d has prev (%d,%d), want (0,0)", m.To, m.Index, m.LogTerm)
		}
		if got := testEntryDigest(m.Entries); got != "[1/1]" {
			t.Errorf("APPEND to %d carries %s, want [1/1]", m.To, got)
		}
	}
}

func TestElectionLost(t *testing.T) {
	// A candidate that a majority has rejected cannot win this term. It steps
	// down rather than spinning, and keeps its term so it does not re-run the
	// same doomed election.
	n := testNewNode(t, 1, []uint64{1, 2, 3})
	n.Campaign()

	for _, id := range []uint64{2, 3} {
		testStep(t, n, &pb.Message{
			From:   id,
			Term:   n.term,
			Type:   pb.MessageType_MESSAGE_TYPE_VOTE_RESP,
			Reject: true,
		})
	}

	if n.state != StateFollower {
		t.Errorf("state = %v, want follower after a quorum of rejections", n.state)
	}
	if n.term != 1 {
		t.Errorf("term = %d, want it unchanged at 1", n.term)
	}
	if n.lead != None {
		t.Errorf("lead = %d, want none", n.lead)
	}
}

func TestElectionSplitVote(t *testing.T) {
	// Two grants and two rejections out of five is neither a quorum nor a
	// quorum of rejections, so the node must stay a candidate and wait for its
	// next randomized timeout rather than guessing.
	n := testNewNode(t, 1, []uint64{1, 2, 3, 4, 5})
	n.Campaign()

	testStep(t, n, &pb.Message{From: 2, Term: n.term, Type: pb.MessageType_MESSAGE_TYPE_VOTE_RESP})
	testStep(t, n, &pb.Message{From: 3, Term: n.term, Type: pb.MessageType_MESSAGE_TYPE_VOTE_RESP, Reject: true})
	testStep(t, n, &pb.Message{From: 4, Term: n.term, Type: pb.MessageType_MESSAGE_TYPE_VOTE_RESP, Reject: true})

	if n.state != StateCandidate {
		t.Errorf("state = %v, want candidate on a split vote", n.state)
	}
	if n.term != 1 {
		t.Errorf("term = %d, want 1", n.term)
	}
}

func TestVoteElectionRestriction(t *testing.T) {
	// Section 5.4.1. A voter refuses any candidate whose log is not at least as
	// up to date as its own; that is what guarantees a new leader already holds
	// every committed entry.
	tests := []struct {
		name        string
		lastLogTerm uint64
		lastIndex   uint64
		wantGrant   bool
	}{
		{"lower last term", 1, 5, false},
		{"equal term, shorter log", 2, 1, false},
		{"equal term, equal length", 2, 2, true},
		{"equal term, longer log", 2, 3, true},
		{"higher last term", 3, 1, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// The voter's own log ends at index 2, term 2.
			ms := testStorage(t, &pb.HardState{Term: 2}, testEntry(1, 1), testEntry(2, 2))
			n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms))

			testStep(t, n, &pb.Message{
				From:    2,
				Term:    3,
				Type:    pb.MessageType_MESSAGE_TYPE_VOTE,
				Index:   tc.lastIndex,
				LogTerm: tc.lastLogTerm,
			})

			rd := testDrainReady(t, n, ms)
			resp := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_VOTE_RESP)
			if len(resp) != 1 {
				t.Fatalf("sent %d VOTE_RESP messages, want 1", len(resp))
			}
			if granted := !resp[0].Reject; granted != tc.wantGrant {
				t.Errorf("granted = %v, want %v", granted, tc.wantGrant)
			}
			wantVote := None
			if tc.wantGrant {
				wantVote = 2
			}
			if n.vote != wantVote {
				t.Errorf("persisted vote = %d, want %d", n.vote, wantVote)
			}
		})
	}
}

func TestVoteAtMostOncePerTerm(t *testing.T) {
	// Section 5.2: one vote per term is what makes at most one leader per term
	// possible. Re-granting to the same candidate is safe and must stay
	// idempotent so a retransmitted request is not mistaken for a second vote.
	ms := NewMemoryStorage()
	n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms))

	vote := func(from uint64) bool {
		t.Helper()
		testStep(t, n, &pb.Message{From: from, Term: 1, Type: pb.MessageType_MESSAGE_TYPE_VOTE})
		rd := testDrainReady(t, n, ms)
		resp := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_VOTE_RESP)
		if len(resp) != 1 {
			t.Fatalf("sent %d VOTE_RESP messages, want 1", len(resp))
		}
		return !resp[0].Reject
	}

	if !vote(2) {
		t.Fatal("first vote request was rejected, want granted")
	}
	if n.vote != 2 {
		t.Fatalf("vote = %d, want 2", n.vote)
	}
	if vote(3) {
		t.Error("granted a second vote in term 1, want rejected")
	}
	if !vote(2) {
		t.Error("re-request from the same candidate was rejected, want granted (idempotent)")
	}
	if n.vote != 2 {
		t.Errorf("vote = %d, want it still 2", n.vote)
	}
}

func TestStepHigherTerm(t *testing.T) {
	// Section 5.1: any message from a higher term proves this node is stale, so
	// it must adopt that term and revert to follower. Only messages that can
	// only come from a leader may also install that leader.
	tests := []struct {
		name     string
		typ      pb.MessageType
		wantLead uint64
	}{
		{"append installs the leader", pb.MessageType_MESSAGE_TYPE_APPEND, 2},
		{"heartbeat installs the leader", pb.MessageType_MESSAGE_TYPE_HEARTBEAT, 2},
		{"snapshot installs the leader", pb.MessageType_MESSAGE_TYPE_SNAPSHOT, 2},
		{"vote leaves the leader unknown", pb.MessageType_MESSAGE_TYPE_VOTE, None},
		{"vote response leaves the leader unknown", pb.MessageType_MESSAGE_TYPE_VOTE_RESP, None},
		{"append response leaves the leader unknown", pb.MessageType_MESSAGE_TYPE_APPEND_RESP, None},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := testNewNode(t, 1, []uint64{1, 2, 3})
			n.Campaign() // term 1, candidate

			testStep(t, n, &pb.Message{From: 2, Term: 5, Type: tc.typ})

			if n.term != 5 {
				t.Errorf("term = %d, want 5", n.term)
			}
			if n.state != StateFollower {
				t.Errorf("state = %v, want follower", n.state)
			}
			if n.lead != tc.wantLead {
				t.Errorf("lead = %d, want %d", n.lead, tc.wantLead)
			}
		})
	}
}

func TestStepLowerTerm(t *testing.T) {
	// A message from an older term carries no information and must never move
	// this node backwards. With CheckQuorum or PreVote on, the node still
	// replies so a stale leader learns its term and steps down promptly instead
	// of waiting for its own timeout.
	tests := []struct {
		name        string
		checkQuorum bool
		preVote     bool
		typ         pb.MessageType
		wantReply   bool
	}{
		{"plain append is dropped", false, false, pb.MessageType_MESSAGE_TYPE_APPEND, false},
		{"plain heartbeat is dropped", false, false, pb.MessageType_MESSAGE_TYPE_HEARTBEAT, false},
		{"checkquorum answers append", true, false, pb.MessageType_MESSAGE_TYPE_APPEND, true},
		{"checkquorum answers heartbeat", true, false, pb.MessageType_MESSAGE_TYPE_HEARTBEAT, true},
		{"prevote answers append", false, true, pb.MessageType_MESSAGE_TYPE_APPEND, true},
		{"prevote answers heartbeat", false, true, pb.MessageType_MESSAGE_TYPE_HEARTBEAT, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ms := testStorage(t, &pb.HardState{Term: 5})
			n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms), func(c *Config) {
				c.CheckQuorum = tc.checkQuorum
				c.PreVote = tc.preVote
			})
			before := n.Status()

			testStep(t, n, &pb.Message{From: 2, Term: 3, Type: tc.typ})

			after := n.Status()
			if after.Term != before.Term || after.RaftState != before.RaftState ||
				after.Lead != before.Lead || after.Commit != before.Commit {
				t.Errorf("state changed: %+v -> %+v", before, after)
			}

			if !tc.wantReply {
				if n.HasReady() {
					t.Errorf("stale message produced work: %v", n.Ready().Messages)
				}
				return
			}

			rd := testDrainReady(t, n, ms)
			resp := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND_RESP)
			if len(resp) != 1 {
				t.Fatalf("sent %d APPEND_RESP messages, want 1", len(resp))
			}
			if resp[0].To != 2 {
				t.Errorf("reply addressed to %d, want 2", resp[0].To)
			}
			if resp[0].Term != 5 {
				t.Errorf("reply carries term %d, want this node's real term 5", resp[0].Term)
			}
		})
	}
}

func TestPreVote(t *testing.T) {
	// PreVote asks "would I win?" without incrementing the term. A node coming
	// back from a partition therefore cannot depose a healthy leader just by
	// having counted higher while it was away.
	newPreVoteNode := func(t *testing.T) (*RaftNode, *MemoryStorage) {
		t.Helper()
		ms := testStorage(t, &pb.HardState{Term: 5})
		n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms), func(c *Config) {
			c.PreVote = true
		})
		return n, ms
	}

	t.Run("campaigning does not bump the term", func(t *testing.T) {
		n, ms := newPreVoteNode(t)
		n.Campaign()

		if n.term != 5 {
			t.Errorf("term = %d, want it untouched at 5", n.term)
		}
		if n.state != StatePreCandidate {
			t.Errorf("state = %v, want pre-candidate", n.state)
		}

		rd := testDrainReady(t, n, ms)
		if len(testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_VOTE)) != 0 {
			t.Error("sent a real VOTE during the pre-vote phase")
		}
		pre := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_PRE_VOTE)
		if len(pre) != 2 {
			t.Fatalf("sent %d PRE_VOTE messages, want 2", len(pre))
		}
		for _, m := range pre {
			if m.Term != 6 {
				t.Errorf("PRE_VOTE.Term = %d, want the hypothetical term 6", m.Term)
			}
		}
		if rd.HardState != nil {
			t.Errorf("HardState = %v, want nil: a pre-vote changes nothing durable", rd.HardState)
		}
	})

	t.Run("a pre-vote quorum starts the real election", func(t *testing.T) {
		n, ms := newPreVoteNode(t)
		n.Campaign()
		testDrainReady(t, n, ms)

		// The granter echoes the hypothetical term it was asked about.
		testStep(t, n, &pb.Message{From: 2, Term: 6, Type: pb.MessageType_MESSAGE_TYPE_PRE_VOTE_RESP})

		if n.state != StateCandidate {
			t.Fatalf("state = %v, want candidate", n.state)
		}
		if n.term != 6 {
			t.Errorf("term = %d, want 6 now that the real election started", n.term)
		}
		rd := testDrainReady(t, n, ms)
		if got := len(testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_VOTE)); got != 2 {
			t.Errorf("sent %d VOTE messages, want 2", got)
		}
	})

	t.Run("pre-vote rejections leave the term untouched", func(t *testing.T) {
		n, ms := newPreVoteNode(t)
		n.Campaign()
		testDrainReady(t, n, ms)

		// A rejecter answers with its own (lower or equal) term.
		for _, id := range []uint64{2, 3} {
			testStep(t, n, &pb.Message{
				From:   id,
				Term:   5,
				Type:   pb.MessageType_MESSAGE_TYPE_PRE_VOTE_RESP,
				Reject: true,
			})
		}

		if n.term != 5 {
			t.Errorf("term = %d, want it untouched at 5", n.term)
		}
		if n.state != StateFollower {
			t.Errorf("state = %v, want follower", n.state)
		}
	})
}

func TestLeaderHeartbeats(t *testing.T) {
	// Heartbeats are what keep followers from timing out. Missing one round
	// would let a healthy cluster start a needless election.
	const heartbeatTick = 3

	ms := NewMemoryStorage()
	n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms), func(c *Config) {
		c.HeartbeatTick = heartbeatTick
	})
	testBecomeLeader(t, n, 2)
	testDrainReady(t, n, ms)

	for round := 1; round <= 2; round++ {
		for i := 1; i < heartbeatTick; i++ {
			n.Tick()
			rd := testDrainReady(t, n, ms)
			if got := len(testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_HEARTBEAT)); got != 0 {
				t.Fatalf("round %d tick %d: sent %d heartbeats, want 0 before tick %d",
					round, i, got, heartbeatTick)
			}
		}

		n.Tick()
		rd := testDrainReady(t, n, ms)
		beats := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_HEARTBEAT)
		if len(beats) != 2 {
			t.Fatalf("round %d: sent %d heartbeats, want one per follower (2)", round, len(beats))
		}
		seen := map[uint64]bool{}
		for _, m := range beats {
			seen[m.To] = true
			if m.Term != n.term {
				t.Errorf("heartbeat to %d carries term %d, want %d", m.To, m.Term, n.term)
			}
		}
		if !seen[2] || !seen[3] {
			t.Errorf("round %d: heartbeat recipients = %v, want 2 and 3", round, seen)
		}
	}
}

func TestCheckQuorum(t *testing.T) {
	// A partitioned leader that keeps believing it leads would happily serve
	// stale reads. CheckQuorum makes it step down once an election timeout
	// passes without a majority answering.
	newLeader := func(t *testing.T) (*RaftNode, *MemoryStorage) {
		t.Helper()
		ms := NewMemoryStorage()
		n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms), func(c *Config) {
			c.CheckQuorum = true
		})
		testBecomeLeader(t, n, 2)
		testDrainReady(t, n, ms)
		return n, ms
	}

	t.Run("steps down without responses", func(t *testing.T) {
		n, ms := newLeader(t)

		for i := 1; i < testElectionTick; i++ {
			n.Tick()
			testDrainReady(t, n, ms)
			if n.state != StateLeader {
				t.Fatalf("tick %d: state = %v, want leader until tick %d", i, n.state, testElectionTick)
			}
		}
		n.Tick()

		if n.state != StateFollower {
			t.Errorf("state = %v, want follower after %d silent ticks", n.state, testElectionTick)
		}
		if n.term != 1 {
			t.Errorf("term = %d, want it unchanged at 1: stepping down is not an election", n.term)
		}
		if n.lead != None {
			t.Errorf("lead = %d, want none", n.lead)
		}
	})

	t.Run("stays leader while a majority answers", func(t *testing.T) {
		n, ms := newLeader(t)

		for i := 1; i < testElectionTick; i++ {
			n.Tick()
			testDrainReady(t, n, ms)
		}
		testStep(t, n, &pb.Message{From: 2, Term: n.term, Type: pb.MessageType_MESSAGE_TYPE_HEARTBEAT_RESP})
		n.Tick()

		if n.state != StateLeader {
			t.Errorf("state = %v, want leader: node 2 plus itself is a majority", n.state)
		}
	})
}

func TestLogReplication(t *testing.T) {
	// The happy path: a proposal is appended locally, shipped with the correct
	// consistency-check coordinates, and committed once a majority stores it.
	ms := NewMemoryStorage()
	n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms))

	testBecomeLeader(t, n, 2)
	testDrainReady(t, n, ms)

	// Follower 2 stores the no-op, which is a majority with the leader itself.
	testStep(t, n, &pb.Message{
		From:  2,
		Term:  n.term,
		Type:  pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
		Index: 1,
	})
	if got := n.Status().Commit; got != 1 {
		t.Fatalf("commit = %d, want 1 once a majority holds index 1", got)
	}
	if pr := n.Status().Progress[2]; pr.Match != 1 || pr.Next != 2 {
		t.Errorf("progress[2] = %+v, want match 1 next 2", pr)
	}
	testDrainReady(t, n, ms)

	index, term, err := n.Propose([]byte("set x=1"))
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if index != 2 || term != 1 {
		t.Errorf("Propose returned %d/%d, want 2/1", index, term)
	}

	rd := testDrainReady(t, n, ms)
	appends := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND)
	if len(appends) != 1 {
		t.Fatalf("sent %d APPEND messages, want 1 (peer 3 is still probing)", len(appends))
	}
	m := appends[0]
	if m.To != 2 {
		t.Errorf("APPEND addressed to %d, want 2", m.To)
	}
	if m.Index != 1 || m.LogTerm != 1 {
		t.Errorf("APPEND prev = (%d,%d), want (1,1)", m.Index, m.LogTerm)
	}
	if m.Commit != 1 {
		t.Errorf("APPEND commit = %d, want 1", m.Commit)
	}
	if got := testEntryDigest(m.Entries); got != "[2/1]" {
		t.Errorf("APPEND carries %s, want [2/1]", got)
	}

	testStep(t, n, &pb.Message{
		From:  2,
		Term:  n.term,
		Type:  pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
		Index: 2,
	})

	st := n.Status()
	if st.Commit != 2 {
		t.Errorf("commit = %d, want 2", st.Commit)
	}
	if pr := st.Progress[2]; pr.Match != 2 || pr.Next != 3 {
		t.Errorf("progress[2] = %+v, want match 2 next 3", pr)
	}
}

func TestCommitOnlyEntriesFromCurrentTerm(t *testing.T) {
	// Figure 8. Replica counts alone are not enough to commit an entry from an
	// earlier term: such an entry can still be overwritten by a future leader.
	// The leader may only count replicas for entries of its own term, and an
	// old entry becomes committed indirectly when a newer one does.
	ms := testStorage(t, &pb.HardState{Term: 1}, testEntry(1, 1))
	n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms))

	testBecomeLeader(t, n, 2) // term 2, no-op appended at index 2
	if n.term != 2 {
		t.Fatalf("term = %d, want 2", n.term)
	}
	if got := n.raftLog.lastIndex(); got != 2 {
		t.Fatalf("last index = %d, want 2 (inherited entry plus the no-op)", got)
	}

	// A majority now holds index 1, an entry from term 1.
	testStep(t, n, &pb.Message{
		From:  2,
		Term:  n.term,
		Type:  pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
		Index: 1,
	})
	if got := n.Status().Commit; got != 0 {
		t.Fatalf("commit = %d, want 0: index 1 belongs to term 1, not the leader's term", got)
	}

	// Once the term-2 no-op is on a majority, both entries commit at once.
	testStep(t, n, &pb.Message{
		From:  2,
		Term:  n.term,
		Type:  pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
		Index: 2,
	})
	if got := n.Status().Commit; got != 2 {
		t.Errorf("commit = %d, want 2", got)
	}
}

func TestAppendConsistencyCheckAndBacktracking(t *testing.T) {
	// Section 5.3. The follower rejects an AppendEntries whose prevLogIndex or
	// prevLogTerm it cannot match, and reports the term of its conflicting
	// entry so the leader can skip a whole term per round trip instead of
	// walking back one index at a time. The follower must then discard its
	// divergent suffix and adopt the leader's.
	leaderStore := testStorage(t, &pb.HardState{Term: 4},
		testEntry(1, 1), testEntry(2, 2), testEntry(3, 2), testEntry(4, 2))
	leader := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(leaderStore))

	followerStore := testStorage(t, &pb.HardState{Term: 3},
		testEntry(1, 1), testEntry(2, 2), testEntry(3, 3), testEntry(4, 3), testEntry(5, 3))
	follower := testNewNode(t, 2, []uint64{1, 2, 3}, testWithStorage(followerStore))

	testBecomeLeader(t, leader, 2) // term 5, no-op at index 5
	rd := testDrainReady(t, leader, leaderStore)

	appends := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND)
	var probe *pb.Message
	for _, m := range appends {
		if m.To == 2 {
			probe = m
		}
	}
	if probe == nil {
		t.Fatalf("leader sent no APPEND to follower 2, got %d messages", len(appends))
	}
	if probe.Index != 4 || probe.LogTerm != 2 {
		t.Fatalf("first probe prev = (%d,%d), want (4,2)", probe.Index, probe.LogTerm)
	}

	testStep(t, follower, probe)
	rd = testDrainReady(t, follower, followerStore)
	resp := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND_RESP)
	if len(resp) != 1 {
		t.Fatalf("follower sent %d APPEND_RESP messages, want 1", len(resp))
	}
	rejection := resp[0]
	if !rejection.Reject {
		t.Fatal("follower accepted an append whose prevLogTerm it does not hold")
	}
	if rejection.Index != 4 {
		t.Errorf("rejection index = %d, want the rejected prevLogIndex 4", rejection.Index)
	}
	// The follower holds term 3 at indexes 3..5, so the newest index at or
	// below the leader's term 2 is index 2.
	if rejection.RejectHint != 2 || rejection.LogTerm != 2 {
		t.Errorf("rejection hint = (%d,%d), want (2,2)", rejection.RejectHint, rejection.LogTerm)
	}

	testStep(t, leader, rejection)
	if pr := leader.prs[2]; pr.Next != 3 {
		t.Errorf("leader next for peer 2 = %d, want 3 after backtracking from 5", pr.Next)
	}

	rd = testDrainReady(t, leader, leaderStore)
	appends = testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND)
	if len(appends) != 1 {
		t.Fatalf("leader sent %d APPEND messages after the rejection, want 1", len(appends))
	}
	retry := appends[0]
	if retry.Index != 2 || retry.LogTerm != 2 {
		t.Errorf("retry prev = (%d,%d), want (2,2)", retry.Index, retry.LogTerm)
	}
	if got := testEntryDigest(retry.Entries); got != "[3/2 4/2 5/5]" {
		t.Errorf("retry carries %s, want [3/2 4/2 5/5]", got)
	}

	testStep(t, follower, retry)
	if got := testEntryDigest(follower.raftLog.allEntries()); got != "[1/1 2/2 3/2 4/2 5/5]" {
		t.Errorf("follower log = %s, want the leader's log [1/1 2/2 3/2 4/2 5/5]", got)
	}

	rd = testDrainReady(t, follower, followerStore)
	resp = testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND_RESP)
	if len(resp) != 1 {
		t.Fatalf("follower sent %d APPEND_RESP messages, want 1", len(resp))
	}
	if resp[0].Reject || resp[0].Index != 5 {
		t.Fatalf("follower answered reject=%v index=%d, want accept at 5", resp[0].Reject, resp[0].Index)
	}

	testStep(t, leader, resp[0])
	pr := leader.prs[2]
	if pr.Match != 5 || pr.Next != 6 || pr.State != ProgressStateReplicate {
		t.Errorf("progress[2] = %v, want match 5 next 6 replicate", pr)
	}
	if got := leader.Status().Commit; got != 5 {
		t.Errorf("commit = %d, want 5 once the logs converged", got)
	}
}

func TestFollowerCommitFollowsLeader(t *testing.T) {
	// A follower must never advance its commit index past the last entry it
	// actually holds: the leader's commit index may cover entries still in
	// flight, and applying an entry it does not have is impossible.
	ms := NewMemoryStorage()
	n := testNewNode(t, 2, []uint64{1, 2, 3}, testWithStorage(ms))

	testStep(t, n, &pb.Message{
		From:    1,
		Term:    1,
		Type:    pb.MessageType_MESSAGE_TYPE_APPEND,
		Index:   0,
		LogTerm: 0,
		Entries: []*pb.Entry{testEntry(1, 1), testEntry(2, 1)},
		Commit:  5, // the leader is ahead of what it has managed to send us
	})

	if got := n.Status().Commit; got != 2 {
		t.Fatalf("commit = %d, want it capped at the last held entry (2)", got)
	}
	rd := testDrainReady(t, n, ms)
	resp := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND_RESP)
	if len(resp) != 1 || resp[0].Reject || resp[0].Index != 2 {
		t.Fatalf("APPEND_RESP = %v, want a single accept at index 2", resp)
	}

	// Once the remaining entries arrive the commit index catches up.
	testStep(t, n, &pb.Message{
		From:    1,
		Term:    1,
		Type:    pb.MessageType_MESSAGE_TYPE_APPEND,
		Index:   2,
		LogTerm: 1,
		Entries: []*pb.Entry{testEntry(3, 1), testEntry(4, 1)},
		Commit:  4,
	})
	if got := n.Status().Commit; got != 4 {
		t.Errorf("commit = %d, want 4", got)
	}
}

func TestSnapshotRestore(t *testing.T) {
	// A follower whose needed entries have been compacted away can only be
	// caught up with a snapshot. Installing it replaces the log wholesale and
	// jumps the commit index to the snapshot index.
	ms := NewMemoryStorage()
	n := testNewNode(t, 2, []uint64{1, 2, 3}, testWithStorage(ms))

	snap := &pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{Index: 10, Term: 2, Voters: []uint64{1, 2, 3}},
		Data:     []byte("state"),
	}
	testStep(t, n, &pb.Message{
		From:     1,
		Term:     2,
		Type:     pb.MessageType_MESSAGE_TYPE_SNAPSHOT,
		Snapshot: snap,
	})

	if got := n.Status().Commit; got != 10 {
		t.Fatalf("commit = %d, want 10", got)
	}
	if got := n.raftLog.lastIndex(); got != 10 {
		t.Errorf("last index = %d, want 10", got)
	}

	rd := testDrainReady(t, n, ms)
	if rd.Snapshot == nil {
		t.Fatal("Ready carries no snapshot, want the one to persist")
	}
	if got := rd.Snapshot.GetMetadata().GetIndex(); got != 10 {
		t.Errorf("Ready snapshot index = %d, want 10", got)
	}
	resp := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND_RESP)
	if len(resp) != 1 {
		t.Fatalf("sent %d APPEND_RESP messages, want 1", len(resp))
	}
	if resp[0].Index != 10 {
		t.Errorf("APPEND_RESP index = %d, want the snapshot index 10", resp[0].Index)
	}
	if got := n.Status().Applied; got != 10 {
		t.Errorf("applied = %d, want 10 after Advance", got)
	}

	// A snapshot the follower has already superseded carries nothing new, and
	// re-installing it would throw away entries it holds beyond the snapshot.
	stale := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: 8, Term: 2}}
	testStep(t, n, &pb.Message{
		From:     1,
		Term:     2,
		Type:     pb.MessageType_MESSAGE_TYPE_SNAPSHOT,
		Snapshot: stale,
	})

	if got := n.Status().Commit; got != 10 {
		t.Errorf("commit = %d, want it unchanged at 10", got)
	}
	rd = testDrainReady(t, n, ms)
	if rd.Snapshot != nil {
		t.Errorf("Ready carries snapshot %v, want none for a stale snapshot",
			rd.Snapshot.GetMetadata())
	}
	resp = testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_APPEND_RESP)
	if len(resp) != 1 || resp[0].Index != 10 {
		t.Fatalf("APPEND_RESP = %v, want a single reply at the real commit index 10", resp)
	}
}

func TestReadIndex(t *testing.T) {
	// ReadIndex serves linearizable reads without writing to the log: the
	// leader names a commit index and proves, via a heartbeat round, that it
	// was still leader when the read was accepted.
	t.Run("single node answers immediately", func(t *testing.T) {
		ms := NewMemoryStorage()
		n := testNewNode(t, 1, []uint64{1}, testWithStorage(ms))
		n.Campaign()
		if n.state != StateLeader {
			t.Fatalf("state = %v, want leader in a single-node cluster", n.state)
		}
		testDrainReady(t, n, ms)

		if err := n.ReadIndex([]byte("r1")); err != nil {
			t.Fatalf("ReadIndex: %v", err)
		}
		rd := testDrainReady(t, n, ms)
		if len(rd.ReadStates) != 1 {
			t.Fatalf("got %d read states, want 1: the leader alone is a quorum", len(rd.ReadStates))
		}
		if got := string(rd.ReadStates[0].RequestCtx); got != "r1" {
			t.Errorf("read state context = %q, want %q", got, "r1")
		}
		if rd.ReadStates[0].Index != 1 {
			t.Errorf("read index = %d, want the committed no-op index 1", rd.ReadStates[0].Index)
		}
	})

	t.Run("leader waits for an entry from its own term", func(t *testing.T) {
		ms := NewMemoryStorage()
		n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms))
		testBecomeLeader(t, n, 2)

		if err := n.ReadIndex([]byte("r1")); err != nil {
			t.Fatalf("ReadIndex: %v", err)
		}
		rd := testDrainReady(t, n, ms)
		if len(rd.ReadStates) != 0 {
			t.Fatalf("got %d read states, want 0 before the term's no-op commits", len(rd.ReadStates))
		}
		for _, m := range testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_HEARTBEAT) {
			if len(m.Context) != 0 {
				t.Fatalf("heartbeat already carries context %q, want the read held back", m.Context)
			}
		}

		// The no-op commits, releasing the pending read.
		testStep(t, n, &pb.Message{
			From:  2,
			Term:  n.term,
			Type:  pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
			Index: 1,
		})
		rd = testDrainReady(t, n, ms)
		beats := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_HEARTBEAT)
		if len(beats) != 2 {
			t.Fatalf("sent %d confirmation heartbeats, want one per follower (2)", len(beats))
		}
		for _, m := range beats {
			if string(m.Context) != "r1" {
				t.Errorf("heartbeat to %d carries context %q, want %q", m.To, m.Context, "r1")
			}
		}
		if len(rd.ReadStates) != 0 {
			t.Fatalf("got %d read states, want 0 before a quorum confirms", len(rd.ReadStates))
		}

		testStep(t, n, &pb.Message{
			From:    2,
			Term:    n.term,
			Type:    pb.MessageType_MESSAGE_TYPE_HEARTBEAT_RESP,
			Context: []byte("r1"),
		})
		rd = testDrainReady(t, n, ms)
		if len(rd.ReadStates) != 1 {
			t.Fatalf("got %d read states, want 1 after a quorum of heartbeat responses", len(rd.ReadStates))
		}
		if got := string(rd.ReadStates[0].RequestCtx); got != "r1" {
			t.Errorf("read state context = %q, want %q", got, "r1")
		}
		if rd.ReadStates[0].Index != 1 {
			t.Errorf("read index = %d, want 1", rd.ReadStates[0].Index)
		}
	})

	t.Run("follower forwards to the leader", func(t *testing.T) {
		ms := NewMemoryStorage()
		n := testNewNode(t, 2, []uint64{1, 2, 3}, testWithStorage(ms))
		testStep(t, n, &pb.Message{From: 1, Term: 1, Type: pb.MessageType_MESSAGE_TYPE_HEARTBEAT})
		testDrainReady(t, n, ms)

		if err := n.ReadIndex([]byte("r2")); err != nil {
			t.Fatalf("ReadIndex: %v", err)
		}
		rd := testDrainReady(t, n, ms)
		fwd := testMessagesOfType(rd, pb.MessageType_MESSAGE_TYPE_READ_INDEX)
		if len(fwd) != 1 {
			t.Fatalf("sent %d READ_INDEX messages, want 1", len(fwd))
		}
		if fwd[0].To != 1 {
			t.Errorf("READ_INDEX addressed to %d, want the leader 1", fwd[0].To)
		}
		if string(fwd[0].Context) != "r2" {
			t.Errorf("READ_INDEX context = %q, want %q", fwd[0].Context, "r2")
		}

		testStep(t, n, &pb.Message{
			From:    1,
			Term:    1,
			Type:    pb.MessageType_MESSAGE_TYPE_READ_INDEX_RESP,
			Index:   7,
			Context: []byte("r2"),
		})
		rd = testDrainReady(t, n, ms)
		if len(rd.ReadStates) != 1 {
			t.Fatalf("got %d read states, want 1", len(rd.ReadStates))
		}
		if rd.ReadStates[0].Index != 7 || string(rd.ReadStates[0].RequestCtx) != "r2" {
			t.Errorf("read state = %+v, want index 7 context %q", rd.ReadStates[0], "r2")
		}
	})
}

func TestReadyAdvanceContract(t *testing.T) {
	// The driver must process exactly one Ready at a time. Overlapping them
	// would let the core drop messages or double-apply entries, so the
	// violations are made loud instead of silent.
	t.Run("Ready twice without Advance panics", func(t *testing.T) {
		n := testNewNode(t, 1, []uint64{1, 2, 3})
		n.Ready()
		testMustPanic(t, "second Ready", func() { n.Ready() })
	})

	t.Run("Advance without Ready panics", func(t *testing.T) {
		n := testNewNode(t, 1, []uint64{1, 2, 3})
		testMustPanic(t, "Advance", func() { n.Advance(Ready{}) })
	})

	t.Run("HardState is emitted only on change", func(t *testing.T) {
		ms := NewMemoryStorage()
		n := testNewNode(t, 1, []uint64{1, 2, 3}, testWithStorage(ms))

		if rd := testDrainReady(t, n, ms); rd.HardState != nil {
			t.Errorf("HardState = %v on an unchanged node, want nil", rd.HardState)
		}

		n.Campaign() // term and vote both change
		rd := testDrainReady(t, n, ms)
		if rd.HardState == nil {
			t.Fatal("HardState = nil after campaigning, want term 1 vote 1")
		}
		if rd.HardState.GetTerm() != 1 || rd.HardState.GetVote() != 1 {
			t.Errorf("HardState = %v, want term 1 vote 1", rd.HardState)
		}

		if rd := testDrainReady(t, n, ms); rd.HardState != nil {
			t.Errorf("HardState = %v with nothing changed since, want nil", rd.HardState)
		}
		if n.HasReady() {
			t.Error("HasReady = true with no pending work, want false")
		}
	})
}

func TestOperationErrors(t *testing.T) {
	t.Run("propose on a non-leader", func(t *testing.T) {
		// Only the leader may append to the log; a follower forwarding blindly
		// would fork it.
		n := testNewNode(t, 1, []uint64{1, 2, 3})
		if _, _, err := n.Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
			t.Errorf("Propose error = %v, want ErrNotLeader", err)
		}
	})

	t.Run("read index with an empty context", func(t *testing.T) {
		// The context is the request's identity; without it the result could
		// not be matched back to a caller.
		n := testNewNode(t, 1, []uint64{1, 2, 3})
		if err := n.ReadIndex(nil); !errors.Is(err, ErrEmptyReadContext) {
			t.Errorf("ReadIndex(nil) error = %v, want ErrEmptyReadContext", err)
		}
		if err := n.ReadIndex([]byte{}); !errors.Is(err, ErrEmptyReadContext) {
			t.Errorf("ReadIndex(empty) error = %v, want ErrEmptyReadContext", err)
		}
	})

	t.Run("read index on a follower with no leader", func(t *testing.T) {
		n := testNewNode(t, 1, []uint64{1, 2, 3})
		if err := n.ReadIndex([]byte("r")); !errors.Is(err, ErrNoLeader) {
			t.Errorf("ReadIndex error = %v, want ErrNoLeader", err)
		}
	})
}

func TestConfigValidation(t *testing.T) {
	// A misconfigured node is a correctness hazard, not a performance one: an
	// ID outside the membership can never be elected, and an election timeout
	// at or below the heartbeat interval guarantees perpetual elections.
	base := func() Config {
		return Config{
			ID:                       1,
			Peers:                    []uint64{1, 2, 3},
			ElectionTick:             testElectionTick,
			HeartbeatTick:            testHeartbeatTick,
			Storage:                  NewMemoryStorage(),
			MaxSizePerMsg:            testMaxSize,
			MaxCommittedSizePerReady: testMaxSize,
			Rand:                     testRand{n: testRandJitter},
		}
	}

	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr bool
	}{
		{"valid", func(*Config) {}, false},
		{"zero id", func(c *Config) { c.ID = 0 }, true},
		{"id not in peers", func(c *Config) { c.ID = 9 }, true},
		{"empty peers", func(c *Config) { c.Peers = nil }, true},
		{"zero peer id", func(c *Config) { c.Peers = []uint64{1, 0, 3} }, true},
		{"duplicate peers", func(c *Config) { c.Peers = []uint64{1, 2, 2} }, true},
		{"zero heartbeat tick", func(c *Config) { c.HeartbeatTick = 0 }, true},
		{"election tick equal to heartbeat tick", func(c *Config) { c.ElectionTick = c.HeartbeatTick }, true},
		{"election tick below heartbeat tick", func(c *Config) { c.ElectionTick = c.HeartbeatTick - 1 }, true},
		{"nil storage", func(c *Config) { c.Storage = nil }, true},
		{"zero max size per msg", func(c *Config) { c.MaxSizePerMsg = 0 }, true},
		{"zero max committed size per ready", func(c *Config) { c.MaxCommittedSizePerReady = 0 }, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mutate(&cfg)

			n, err := NewRaftNode(cfg)
			switch {
			case tc.wantErr && err == nil:
				t.Errorf("NewRaftNode(%+v) = nil error, want an error", cfg)
			case !tc.wantErr && err != nil:
				t.Errorf("NewRaftNode: unexpected error %v", err)
			case !tc.wantErr && n == nil:
				t.Error("NewRaftNode returned a nil node without an error")
			}
		})
	}
}
