// Package raft implements the Raft consensus algorithm as a pure, deterministic
// state machine.
//
// RaftNode performs no I/O: it never touches the network, the disk or the
// clock. Time advances only when the caller invokes Tick, incoming RPCs arrive
// only through Step, and everything the node wants the outside world to do is
// returned from Ready. A driver (see internal/node) supplies the I/O.
//
// The payoff is testability. A cluster of RaftNodes can be run entirely inside
// a single goroutine against a simulated network, thousands of logical ticks
// per second, with every scheduling decision derived from a seed. A failing run
// is reproduced exactly by replaying that seed.
package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"

	pb "github.com/jereenv/raftlet/proto/raftpb"
)

var (
	// ErrNotLeader is returned by Propose on a node that is not the leader.
	ErrNotLeader = errors.New("raft: node is not the leader")
	// ErrNoLeader is returned when an operation needs a leader and none is
	// currently known.
	ErrNoLeader = errors.New("raft: no leader is currently known")
	// ErrEmptyReadContext is returned by ReadIndex when given an empty context.
	// The context identifies the request and must be unique.
	ErrEmptyReadContext = errors.New("raft: read index context must not be empty")
)

// Rand is the source of the election timeout jitter. Injecting it is what
// makes a whole cluster's behaviour reproducible from a single seed.
type Rand interface {
	// IntN returns a pseudo-random number in [0, n).
	IntN(n int) int
}

// Logger receives human-readable state transition messages. Logging is the one
// side effect the core permits, and it never influences a decision.
type Logger interface {
	Logf(format string, args ...any)
}

type nopLogger struct{}

func (nopLogger) Logf(string, ...any) {}

// Config configures a RaftNode.
type Config struct {
	// ID is this node's identifier. It must be non-zero and appear in Peers.
	ID uint64

	// Peers is the full cluster membership, including ID. raftlet uses a
	// static configuration; see DESIGN.md for why membership changes are out
	// of scope.
	Peers []uint64

	// ElectionTick is how many Tick calls must pass without hearing from a
	// leader before a follower starts an election. The actual timeout is
	// randomized in [ElectionTick, 2*ElectionTick) to break vote splits.
	ElectionTick int

	// HeartbeatTick is how many Tick calls pass between leader heartbeats.
	// It must be well below ElectionTick.
	HeartbeatTick int

	// Storage holds the durable log and snapshot.
	Storage Storage

	// Applied is the index the state machine has already applied. Set it on
	// restart so entries are not applied twice.
	Applied uint64

	// MaxSizePerMsg caps the encoded size of the entries in one AppendEntries.
	MaxSizePerMsg uint64

	// MaxCommittedSizePerReady caps the encoded size of the committed entries
	// returned by a single Ready, bounding how much the driver applies at once.
	MaxCommittedSizePerReady uint64

	// PreVote enables the PreVote extension, which stops a node returning from
	// a partition with an inflated term from deposing a healthy leader.
	PreVote bool

	// CheckQuorum makes a leader step down when it stops hearing from a
	// majority. Without it a partitioned leader keeps believing it leads.
	CheckQuorum bool

	// Rand supplies election timeout jitter. If nil, a PCG source seeded from
	// ID is used, which is deterministic across restarts but still differs
	// between nodes.
	Rand Rand

	// Logger receives state transition messages. If nil, logging is disabled.
	Logger Logger
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("raft: node ID must not be zero")
	}
	if len(c.Peers) == 0 {
		return errors.New("raft: peers must not be empty")
	}
	seen := make(map[uint64]struct{}, len(c.Peers))
	found := false
	for _, id := range c.Peers {
		if id == None {
			return errors.New("raft: peer ID must not be zero")
		}
		if _, dup := seen[id]; dup {
			return fmt.Errorf("raft: duplicate peer ID %d", id)
		}
		seen[id] = struct{}{}
		if id == c.ID {
			found = true
		}
	}
	if !found {
		return fmt.Errorf("raft: node ID %d is not in the peer list", c.ID)
	}
	if c.HeartbeatTick <= 0 {
		return errors.New("raft: heartbeat tick must be positive")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("raft: election tick must be greater than heartbeat tick")
	}
	if c.Storage == nil {
		return errors.New("raft: storage must not be nil")
	}
	if c.MaxSizePerMsg == 0 {
		return errors.New("raft: max size per message must be positive")
	}
	if c.MaxCommittedSizePerReady == 0 {
		return errors.New("raft: max committed size per ready must be positive")
	}
	return nil
}

// RaftNode is a single Raft replica's state machine.
//
// It is not safe for concurrent use. The driver is expected to own it from a
// single goroutine.
type RaftNode struct {
	id uint64

	term uint64
	vote uint64
	lead uint64

	state   StateType
	raftLog *raftLog

	// peers is the static membership, sorted so that iteration order (and
	// therefore message order) is deterministic.
	peers []uint64
	prs   map[uint64]*Progress

	// votes records the responses to the election currently in progress.
	votes map[uint64]bool

	// msgs accumulates outbound messages until the next Ready.
	msgs []*pb.Message

	readOnly   *readOnly
	readStates []ReadState
	// pendingReadIndexMessages holds reads accepted before the leader has
	// committed an entry in its own term. See DESIGN.md ("ReadIndex").
	pendingReadIndexMessages []*pb.Message

	electionElapsed  int
	heartbeatElapsed int

	electionTimeout           int
	heartbeatTimeout          int
	randomizedElectionTimeout int

	preVote     bool
	checkQuorum bool

	rnd    Rand
	logger Logger

	maxMsgSize               uint64
	maxCommittedSizePerReady uint64

	prevSoftSt   SoftState
	prevHardSt   *pb.HardState
	readyPending bool

	// matchBuf is scratch space for the commit index computation, kept around
	// so the hot path does not allocate.
	matchBuf []uint64
}

// NewRaftNode creates a node, restoring any state already present in Storage.
func NewRaftNode(cfg Config) (*RaftNode, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	rl, err := newLog(cfg.Storage, cfg.MaxCommittedSizePerReady)
	if err != nil {
		return nil, err
	}

	hs, err := cfg.Storage.InitialState()
	if err != nil {
		return nil, err
	}

	peers := append([]uint64(nil), cfg.Peers...)
	sort.Slice(peers, func(i, j int) bool { return peers[i] < peers[j] })

	logger := cfg.Logger
	if logger == nil {
		logger = nopLogger{}
	}
	rnd := cfg.Rand
	if rnd == nil {
		rnd = rand.New(rand.NewPCG(cfg.ID, cfg.ID))
	}

	r := &RaftNode{
		id:                       cfg.ID,
		raftLog:                  rl,
		peers:                    peers,
		prs:                      make(map[uint64]*Progress, len(peers)),
		readOnly:                 newReadOnly(),
		electionTimeout:          cfg.ElectionTick,
		heartbeatTimeout:         cfg.HeartbeatTick,
		preVote:                  cfg.PreVote,
		checkQuorum:              cfg.CheckQuorum,
		rnd:                      rnd,
		logger:                   logger,
		maxMsgSize:               cfg.MaxSizePerMsg,
		maxCommittedSizePerReady: cfg.MaxCommittedSizePerReady,
		matchBuf:                 make([]uint64, 0, len(peers)),
	}

	// A node's term can never be older than the newest entry in its log: the
	// term is persisted before any entry from it is accepted. Recovering from
	// storage that violates this means the durable state is corrupt, and
	// carrying on would let the node vote twice in one term.
	if last := rl.lastIndex(); last > 0 {
		lastTerm, err := rl.term(last)
		if err != nil {
			return nil, fmt.Errorf("raft: reading the term of the last log entry: %w", err)
		}
		if hs.GetTerm() < lastTerm {
			return nil, fmt.Errorf(
				"raft: corrupt state: persisted term %d is older than the term %d of log entry %d",
				hs.GetTerm(), lastTerm, last)
		}
	}

	r.becomeFollower(hs.GetTerm(), None)
	// becomeFollower resets the term only when it differs, so restore the vote
	// explicitly afterwards.
	r.vote = hs.GetVote()
	if hs.GetCommit() > 0 {
		if hs.GetCommit() > r.raftLog.lastIndex() {
			return nil, fmt.Errorf("raft: persisted commit %d exceeds last log index %d",
				hs.GetCommit(), r.raftLog.lastIndex())
		}
		r.raftLog.committed = hs.GetCommit()
	}
	if cfg.Applied > 0 {
		if cfg.Applied > r.raftLog.committed {
			return nil, fmt.Errorf("raft: applied %d exceeds commit %d", cfg.Applied, r.raftLog.committed)
		}
		r.raftLog.appliedTo(cfg.Applied)
	}

	r.prevSoftSt = r.softState()
	r.prevHardSt = r.hardState()
	return r, nil
}

// ID returns this node's identifier.
func (r *RaftNode) ID() uint64 { return r.id }

func (r *RaftNode) quorum() int { return len(r.peers)/2 + 1 }

func (r *RaftNode) promotable() bool {
	_, ok := r.prs[r.id]
	return ok
}

func (r *RaftNode) softState() SoftState {
	return SoftState{Lead: r.lead, RaftState: r.state}
}

func (r *RaftNode) hardState() *pb.HardState {
	return &pb.HardState{Term: r.term, Vote: r.vote, Commit: r.raftLog.committed}
}

// send queues an outbound message, filling in From and Term.
func (r *RaftNode) send(m *pb.Message) {
	m.From = r.id
	switch m.Type {
	case pb.MessageType_MESSAGE_TYPE_VOTE,
		pb.MessageType_MESSAGE_TYPE_VOTE_RESP,
		pb.MessageType_MESSAGE_TYPE_PRE_VOTE,
		pb.MessageType_MESSAGE_TYPE_PRE_VOTE_RESP:
		// Election messages carry a term chosen by the caller: a PreVote is
		// sent at term+1 without adopting it, and a rejection echoes the
		// rejecter's term.
		if m.Term == 0 {
			panic(fmt.Sprintf("raft: election message %v must carry a term", m.Type))
		}
	default:
		if m.Term != 0 {
			panic(fmt.Sprintf("raft: message %v must not set a term (got %d)", m.Type, m.Term))
		}
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

// Tick advances logical time by one unit.
func (r *RaftNode) Tick() {
	switch r.state {
	case StateLeader:
		r.tickHeartbeat()
	default:
		r.tickElection()
	}
}

func (r *RaftNode) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.electionElapsed >= r.randomizedElectionTimeout {
		r.electionElapsed = 0
		r.hup()
	}
}

func (r *RaftNode) tickHeartbeat() {
	r.heartbeatElapsed++
	r.electionElapsed++

	if r.checkQuorum && r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if !r.hasQuorumActive() {
			// We have lost contact with a majority, so we cannot still be the
			// legitimate leader. Stepping down stops us from serving reads
			// that a new leader may already have superseded.
			r.logger.Logf("node %d: stepping down at term %d, quorum lost", r.id, r.term)
			r.becomeFollower(r.term, None)
		}
	}

	if r.state != StateLeader {
		return
	}

	r.retryStalledSnapshots()

	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		r.bcastHeartbeat()
	}
}

// retryStalledSnapshots gives up on snapshots that were never acknowledged.
//
// The transport is best effort, so a snapshot can be lost in flight, and the
// follower can crash while installing one. Either way no response ever arrives,
// and because a peer in Snapshot state is paused, that follower would never
// receive another append: it would sit permanently behind while the rest of the
// cluster made progress. Abandoning the attempt returns it to probing, which
// re-sends the snapshot, or plain entries if the log now reaches back far
// enough.
func (r *RaftNode) retryStalledSnapshots() {
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		pr := r.prs[id]
		if pr.State != ProgressStateSnapshot {
			continue
		}
		pr.SnapshotWait++
		if pr.SnapshotWait < r.electionTimeout {
			continue
		}
		r.logger.Logf("node %d: snapshot at index %d to %d was never acknowledged, retrying",
			r.id, pr.PendingSnapshot, id)
		pr.becomeProbe()
		r.sendAppend(id)
	}
}

// hasQuorumActive reports whether a majority responded since the last check,
// and resets the flags for the next window.
func (r *RaftNode) hasQuorumActive() bool {
	active := 0
	for _, id := range r.peers {
		pr := r.prs[id]
		if id == r.id {
			active++
			pr.RecentActive = true
			continue
		}
		if pr.RecentActive {
			active++
		}
		pr.RecentActive = false
	}
	return active >= r.quorum()
}

func (r *RaftNode) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + r.rnd.IntN(r.electionTimeout)
}

func (r *RaftNode) reset(term uint64) {
	if r.term != term {
		r.term = term
		r.vote = None
	}
	r.lead = None

	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.resetRandomizedElectionTimeout()

	r.votes = make(map[uint64]bool, len(r.peers))

	lastIndex := r.raftLog.lastIndex()
	r.prs = make(map[uint64]*Progress, len(r.peers))
	for _, id := range r.peers {
		pr := &Progress{Next: lastIndex + 1}
		if id == r.id {
			pr.Match = lastIndex
			pr.RecentActive = true
		}
		r.prs[id] = pr
	}

	r.readOnly.reset()
	r.pendingReadIndexMessages = nil
}

func (r *RaftNode) becomeFollower(term uint64, lead uint64) {
	r.reset(term)
	r.state = StateFollower
	r.lead = lead
	r.logger.Logf("node %d: became follower at term %d (leader %d)", r.id, r.term, lead)
}

func (r *RaftNode) becomePreCandidate() {
	if r.state == StateLeader {
		panic("raft: invalid transition from leader to pre-candidate")
	}
	// A pre-candidate does not touch its term or vote: the whole point is to
	// find out whether an election could succeed without disrupting anything.
	r.state = StatePreCandidate
	r.votes = make(map[uint64]bool, len(r.peers))
	r.lead = None
	r.logger.Logf("node %d: became pre-candidate at term %d", r.id, r.term)
}

func (r *RaftNode) becomeCandidate() {
	if r.state == StateLeader {
		panic("raft: invalid transition from leader to candidate")
	}
	r.reset(r.term + 1)
	r.vote = r.id
	r.state = StateCandidate
	r.logger.Logf("node %d: became candidate at term %d", r.id, r.term)
}

func (r *RaftNode) becomeLeader() {
	if r.state == StateFollower {
		panic("raft: invalid transition from follower to leader")
	}
	r.reset(r.term)
	r.lead = r.id
	r.state = StateLeader
	r.prs[r.id].becomeReplicate()

	// Append an empty entry so that the new leader can commit something from
	// its own term. Until it does, it cannot know which entries inherited from
	// previous terms are committed, so it must not serve reads or advance the
	// commit index on their behalf (Raft paper, figure 8).
	r.appendEntry(&pb.Entry{Type: pb.EntryType_ENTRY_TYPE_NOOP})
	r.logger.Logf("node %d: became leader at term %d", r.id, r.term)
}

// hup starts an election, going through PreVote first when enabled.
func (r *RaftNode) hup() {
	if r.state == StateLeader || !r.promotable() {
		return
	}
	if r.preVote {
		r.campaign(campaignPreElection)
	} else {
		r.campaign(campaignElection)
	}
}

type campaignType uint8

const (
	campaignPreElection campaignType = iota
	campaignElection
)

func (r *RaftNode) campaign(t campaignType) {
	var (
		term    uint64
		voteMsg pb.MessageType
	)
	if t == campaignPreElection {
		r.becomePreCandidate()
		voteMsg = pb.MessageType_MESSAGE_TYPE_PRE_VOTE
		// The pre-vote asks peers about the term we would move to, without
		// actually moving to it.
		term = r.term + 1
	} else {
		r.becomeCandidate()
		voteMsg = pb.MessageType_MESSAGE_TYPE_VOTE
		term = r.term
	}

	if granted, _ := r.poll(r.id, true); granted >= r.quorum() {
		// Single-node cluster: we have already won.
		if t == campaignPreElection {
			r.campaign(campaignElection)
		} else {
			r.becomeLeader()
		}
		return
	}

	lastIndex := r.raftLog.lastIndex()
	lastTerm := r.raftLog.lastTerm()
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		r.send(&pb.Message{
			To:      id,
			Term:    term,
			Type:    voteMsg,
			Index:   lastIndex,
			LogTerm: lastTerm,
		})
	}
}

// poll records a vote and returns the running granted and rejected counts.
func (r *RaftNode) poll(id uint64, granted bool) (int, int) {
	if _, ok := r.votes[id]; !ok {
		r.votes[id] = granted
	}
	var g, rj int
	for _, v := range r.votes {
		if v {
			g++
		} else {
			rj++
		}
	}
	return g, rj
}

// Campaign starts an election immediately. It exists so that a driver or a
// test can force an election rather than waiting for a timeout.
func (r *RaftNode) Campaign() {
	r.hup()
}

// Propose appends a command to the log and returns the index and term it was
// assigned. Only a leader can propose.
//
// The index and term together identify the proposal: if a different entry ends
// up committed at that index, the proposal was lost to a leader change and the
// caller must retry.
func (r *RaftNode) Propose(data []byte) (index, term uint64, err error) {
	if r.state != StateLeader {
		return 0, 0, ErrNotLeader
	}
	e := &pb.Entry{Type: pb.EntryType_ENTRY_TYPE_NORMAL, Data: data}
	r.appendEntry(e)
	r.bcastAppend()
	return e.Index, e.Term, nil
}

// ReadIndex starts a linearizable read. ctx uniquely identifies the request
// and is echoed back in the resulting ReadState (or forwarded to the leader
// and returned in a READ_INDEX_RESP).
func (r *RaftNode) ReadIndex(ctx []byte) error {
	if len(ctx) == 0 {
		return ErrEmptyReadContext
	}
	if r.state == StateLeader {
		r.handleReadIndexRequest(&pb.Message{From: r.id, Context: ctx})
		return nil
	}
	if r.lead == None {
		return ErrNoLeader
	}
	r.send(&pb.Message{
		To:      r.lead,
		Type:    pb.MessageType_MESSAGE_TYPE_READ_INDEX,
		Context: ctx,
	})
	return nil
}

func (r *RaftNode) appendEntry(es ...*pb.Entry) {
	li := r.raftLog.lastIndex()
	for i, e := range es {
		e.Term = r.term
		e.Index = li + 1 + uint64(i)
	}
	li = r.raftLog.append(es)
	r.prs[r.id].maybeUpdate(li)
	r.maybeCommit()
}

// maybeCommit advances the commit index to the highest index replicated on a
// majority, provided that entry belongs to the current term.
func (r *RaftNode) maybeCommit() bool {
	r.matchBuf = r.matchBuf[:0]
	for _, id := range r.peers {
		r.matchBuf = append(r.matchBuf, r.prs[id].Match)
	}
	sort.Slice(r.matchBuf, func(i, j int) bool { return r.matchBuf[i] > r.matchBuf[j] })
	// With the match indexes in descending order, the element at quorum-1 is
	// the highest index that a majority has reached.
	mci := r.matchBuf[r.quorum()-1]
	return r.raftLog.maybeCommit(mci, r.term)
}

func (r *RaftNode) bcastAppend() {
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		r.sendAppend(id)
	}
}

func (r *RaftNode) sendAppend(to uint64) {
	r.maybeSendAppend(to, true)
}

// maybeSendAppend sends an AppendEntries (or a snapshot, when the follower
// needs entries that have been compacted away). It returns false when nothing
// was sent.
func (r *RaftNode) maybeSendAppend(to uint64, sendIfEmpty bool) bool {
	pr := r.prs[to]
	if pr.isPaused() {
		return false
	}

	prevTerm, errTerm := r.raftLog.term(pr.Next - 1)
	ents, errEnts := r.raftLog.entries(pr.Next, r.maxMsgSize)
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}

	if errTerm != nil || errEnts != nil {
		return r.sendSnapshot(to, pr)
	}

	m := &pb.Message{
		To:      to,
		Type:    pb.MessageType_MESSAGE_TYPE_APPEND,
		Index:   pr.Next - 1,
		LogTerm: prevTerm,
		Entries: ents,
		Commit:  r.raftLog.committed,
	}
	switch pr.State {
	case ProgressStateReplicate:
		if n := len(ents); n != 0 {
			pr.optimisticUpdate(ents[n-1].Index)
		}
	case ProgressStateProbe:
		pr.ProbeSent = true
	}
	r.send(m)
	return true
}

func (r *RaftNode) sendSnapshot(to uint64, pr *Progress) bool {
	// Only send a snapshot to a peer we believe is reachable; otherwise a dead
	// follower would make us repeatedly serialize state for nobody.
	if !pr.RecentActive {
		return false
	}
	snap, err := r.raftLog.snapshot()
	if err != nil {
		if errors.Is(err, ErrSnapshotUnavailable) {
			r.logger.Logf("node %d: snapshot for %d temporarily unavailable", r.id, to)
			return false
		}
		panic(fmt.Sprintf("raft: unexpected error obtaining snapshot: %v", err))
	}
	if snap.GetMetadata().GetIndex() == 0 {
		// No snapshot exists yet, so there is nothing we can send. This can
		// only happen if the log was compacted without a snapshot being taken.
		panic("raft: need a snapshot to catch up a follower but none exists")
	}
	pr.becomeSnapshot(snap.GetMetadata().GetIndex())
	r.logger.Logf("node %d: sending snapshot at index %d to %d",
		r.id, snap.GetMetadata().GetIndex(), to)
	r.send(&pb.Message{
		To:       to,
		Type:     pb.MessageType_MESSAGE_TYPE_SNAPSHOT,
		Snapshot: snap,
	})
	return true
}

func (r *RaftNode) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.lastPendingRequestCtx())
}

func (r *RaftNode) bcastHeartbeatWithCtx(ctx []byte) {
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		r.sendHeartbeat(id, ctx)
	}
}

func (r *RaftNode) sendHeartbeat(to uint64, ctx []byte) {
	pr := r.prs[to]
	// A heartbeat must never advance a follower's commit index past what that
	// follower actually holds, so cap it at the known match index.
	commit := min(pr.Match, r.raftLog.committed)
	r.send(&pb.Message{
		To:      to,
		Type:    pb.MessageType_MESSAGE_TYPE_HEARTBEAT,
		Commit:  commit,
		Context: ctx,
	})
}

// Step feeds an incoming message into the state machine.
func (r *RaftNode) Step(m *pb.Message) error {
	if m == nil {
		return errors.New("raft: nil message")
	}
	if m.Type == pb.MessageType_MESSAGE_TYPE_UNSPECIFIED {
		return fmt.Errorf("raft: message from %d has no type", m.From)
	}
	if m.To != 0 && m.To != r.id {
		return fmt.Errorf("raft: message addressed to %d delivered to %d", m.To, r.id)
	}

	switch {
	case m.Term == 0:
		// A term-less message can only come from a buggy peer.
		return fmt.Errorf("raft: message %v from %d has no term", m.Type, m.From)

	case m.Term > r.term:
		if m.Type == pb.MessageType_MESSAGE_TYPE_VOTE || m.Type == pb.MessageType_MESSAGE_TYPE_PRE_VOTE {
			// Leader lease: if we heard from the leader within the last
			// election timeout, a candidate cannot legitimately have timed
			// out, so ignore it rather than disrupt a healthy leader.
			inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
			if inLease {
				return nil
			}
		}

		switch {
		case m.Type == pb.MessageType_MESSAGE_TYPE_PRE_VOTE:
			// A pre-vote carries a hypothetical term. Adopting it would defeat
			// the purpose of pre-voting.
		case m.Type == pb.MessageType_MESSAGE_TYPE_PRE_VOTE_RESP && !m.Reject:
			// Our own pre-vote was granted at the hypothetical term. We move
			// to that term only once we have a quorum, in campaign().
		case m.Type == pb.MessageType_MESSAGE_TYPE_APPEND ||
			m.Type == pb.MessageType_MESSAGE_TYPE_HEARTBEAT ||
			m.Type == pb.MessageType_MESSAGE_TYPE_SNAPSHOT:
			r.becomeFollower(m.Term, m.From)
		default:
			r.becomeFollower(m.Term, None)
		}

	case m.Term < r.term:
		switch {
		case (r.checkQuorum || r.preVote) &&
			(m.Type == pb.MessageType_MESSAGE_TYPE_HEARTBEAT || m.Type == pb.MessageType_MESSAGE_TYPE_APPEND):
			// Our term may be ahead only because a partitioned peer inflated
			// it, or because we are a stale leader's follower. Replying with
			// our current term lets the sender find out and step down, rather
			// than the message being silently dropped.
			r.send(&pb.Message{To: m.From, Type: pb.MessageType_MESSAGE_TYPE_APPEND_RESP})
		case m.Type == pb.MessageType_MESSAGE_TYPE_PRE_VOTE:
			// Tell the pre-candidate our term so it learns it cannot win.
			r.send(&pb.Message{
				To:     m.From,
				Term:   r.term,
				Type:   pb.MessageType_MESSAGE_TYPE_PRE_VOTE_RESP,
				Reject: true,
			})
		}
		return nil
	}

	switch m.Type {
	case pb.MessageType_MESSAGE_TYPE_VOTE, pb.MessageType_MESSAGE_TYPE_PRE_VOTE:
		r.handleVoteRequest(m)
	default:
		switch r.state {
		case StateLeader:
			r.stepLeader(m)
		case StateCandidate, StatePreCandidate:
			r.stepCandidate(m)
		case StateFollower:
			r.stepFollower(m)
		}
	}
	return nil
}

func (r *RaftNode) handleVoteRequest(m *pb.Message) {
	respType := pb.MessageType_MESSAGE_TYPE_VOTE_RESP
	if m.Type == pb.MessageType_MESSAGE_TYPE_PRE_VOTE {
		respType = pb.MessageType_MESSAGE_TYPE_PRE_VOTE_RESP
	}

	// We can vote if we have already voted for this candidate (making the RPC
	// idempotent under retransmission), if we have not voted and know of no
	// leader in this term, or if this is a pre-vote for a future term, which
	// commits us to nothing.
	canVote := r.vote == m.From ||
		(r.vote == None && r.lead == None) ||
		(m.Type == pb.MessageType_MESSAGE_TYPE_PRE_VOTE && m.Term > r.term)

	if canVote && r.raftLog.isUpToDate(m.Index, m.LogTerm) {
		r.send(&pb.Message{To: m.From, Term: m.Term, Type: respType})
		if m.Type == pb.MessageType_MESSAGE_TYPE_VOTE {
			// Only a real vote resets the election timer and is persisted;
			// otherwise a stream of pre-votes could keep a follower from ever
			// starting its own election.
			r.electionElapsed = 0
			r.vote = m.From
		}
		return
	}

	// A rejection carries our own term so the candidate learns where the
	// cluster really is. A node that has never seen a term has nothing to
	// report, so it echoes the requester's instead: an election message may
	// never carry term zero, and a silent drop would leave the candidate
	// waiting for a reply that never comes.
	respTerm := r.term
	if respTerm == 0 {
		respTerm = m.Term
	}
	r.send(&pb.Message{To: m.From, Term: respTerm, Type: respType, Reject: true})
}

func (r *RaftNode) stepLeader(m *pb.Message) {
	pr, ok := r.prs[m.From]
	if !ok && m.From != r.id {
		// A message from a node outside the configuration.
		return
	}

	switch m.Type {
	case pb.MessageType_MESSAGE_TYPE_APPEND_RESP:
		pr.RecentActive = true
		if m.Reject {
			r.handleAppendRejection(m, pr)
			return
		}

		oldPaused := pr.isPaused()
		if !pr.maybeUpdate(m.Index) && !(pr.Match == m.Index && pr.State == ProgressStateProbe) {
			return
		}
		switch {
		case pr.State == ProgressStateProbe:
			pr.becomeReplicate()
		case pr.State == ProgressStateSnapshot && pr.Match+1 >= r.raftLog.firstIndex():
			// The snapshot took hold; resume normal replication.
			pr.becomeProbe()
			pr.becomeReplicate()
		}

		if r.maybeCommit() {
			r.releasePendingReadIndexMessages()
			r.bcastAppend()
		} else if oldPaused {
			r.sendAppend(m.From)
		} else {
			// Keep the pipeline full while the follower still lags.
			for r.maybeSendAppend(m.From, false) {
			}
		}

	case pb.MessageType_MESSAGE_TYPE_HEARTBEAT_RESP:
		pr.RecentActive = true
		pr.ProbeSent = false
		if pr.Match < r.raftLog.lastIndex() {
			r.sendAppend(m.From)
		}
		if len(m.Context) == 0 {
			return
		}
		if len(r.readOnly.recvAck(m.From, m.Context)) < r.quorum() {
			return
		}
		// A majority confirmed we were still leader when the read was issued,
		// so every read queued up to this one can be answered.
		for _, rs := range r.readOnly.advance(m.Context) {
			r.deliverReadIndex(rs.req, rs.index)
		}

	case pb.MessageType_MESSAGE_TYPE_READ_INDEX:
		r.handleReadIndexRequest(m)
	}
}

func (r *RaftNode) handleAppendRejection(m *pb.Message, pr *Progress) {
	// The follower tells us the term of its conflicting entry. Finding the
	// last index at or below that term lets us skip an entire term of entries
	// in one round trip instead of decrementing one index at a time.
	nextProbeIdx := m.RejectHint
	if m.LogTerm > 0 {
		nextProbeIdx, _ = r.raftLog.findConflictByTerm(m.RejectHint, m.LogTerm)
	}
	if !pr.maybeDecrTo(m.Index, nextProbeIdx) {
		return
	}
	if pr.State == ProgressStateReplicate {
		pr.becomeProbe()
	}
	r.sendAppend(m.From)
}

func (r *RaftNode) stepCandidate(m *pb.Message) {
	// A pre-candidate is still logically at its old term, so it must only
	// count pre-vote responses; a candidate must only count real ones.
	respType := pb.MessageType_MESSAGE_TYPE_VOTE_RESP
	if r.state == StatePreCandidate {
		respType = pb.MessageType_MESSAGE_TYPE_PRE_VOTE_RESP
	}

	switch {
	case m.Type == pb.MessageType_MESSAGE_TYPE_APPEND:
		r.becomeFollower(m.Term, m.From)
		r.handleAppendEntries(m)
	case m.Type == pb.MessageType_MESSAGE_TYPE_HEARTBEAT:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	case m.Type == pb.MessageType_MESSAGE_TYPE_SNAPSHOT:
		r.becomeFollower(m.Term, m.From)
		r.handleSnapshot(m)
	case m.Type == respType:
		granted, rejected := r.poll(m.From, !m.Reject)
		switch {
		case granted >= r.quorum():
			if r.state == StatePreCandidate {
				r.campaign(campaignElection)
			} else {
				r.becomeLeader()
				r.bcastAppend()
			}
		case rejected >= r.quorum():
			// We cannot win this election; wait for the next timeout rather
			// than spinning.
			r.becomeFollower(r.term, None)
		}
	}
}

func (r *RaftNode) stepFollower(m *pb.Message) {
	switch m.Type {
	case pb.MessageType_MESSAGE_TYPE_APPEND:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppendEntries(m)
	case pb.MessageType_MESSAGE_TYPE_HEARTBEAT:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleHeartbeat(m)
	case pb.MessageType_MESSAGE_TYPE_SNAPSHOT:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleSnapshot(m)
	case pb.MessageType_MESSAGE_TYPE_READ_INDEX_RESP:
		r.readStates = append(r.readStates, ReadState{
			Index:      m.Index,
			RequestCtx: m.Context,
		})
	}
}

func (r *RaftNode) handleAppendEntries(m *pb.Message) {
	if m.Index < r.raftLog.committed {
		// The leader is behind on what we know is committed; tell it where we
		// really are so it can catch up quickly.
		r.send(&pb.Message{
			To:    m.From,
			Type:  pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
			Index: r.raftLog.committed,
		})
		return
	}

	if lastIndex, ok := r.raftLog.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries); ok {
		r.send(&pb.Message{
			To:    m.From,
			Type:  pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
			Index: lastIndex,
		})
		return
	}

	// The consistency check failed. Report the term of our conflicting entry
	// and the first index we hold at or below it.
	hintIndex := min(m.Index, r.raftLog.lastIndex())
	hintIndex, hintTerm := r.raftLog.findConflictByTerm(hintIndex, m.LogTerm)
	r.send(&pb.Message{
		To:         m.From,
		Type:       pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
		Index:      m.Index,
		Reject:     true,
		RejectHint: hintIndex,
		LogTerm:    hintTerm,
	})
}

func (r *RaftNode) handleHeartbeat(m *pb.Message) {
	r.raftLog.commitTo(m.Commit)
	r.send(&pb.Message{
		To:      m.From,
		Type:    pb.MessageType_MESSAGE_TYPE_HEARTBEAT_RESP,
		Context: m.Context,
	})
}

func (r *RaftNode) handleSnapshot(m *pb.Message) {
	if r.restore(m.Snapshot) {
		r.send(&pb.Message{
			To:    m.From,
			Type:  pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
			Index: r.raftLog.lastIndex(),
		})
		return
	}
	r.send(&pb.Message{
		To:    m.From,
		Type:  pb.MessageType_MESSAGE_TYPE_APPEND_RESP,
		Index: r.raftLog.committed,
	})
}

// restore installs a snapshot received from the leader. It returns false when
// the snapshot is unnecessary.
func (r *RaftNode) restore(s *pb.Snapshot) bool {
	if s == nil || s.GetMetadata() == nil {
		return false
	}
	if s.GetMetadata().GetIndex() <= r.raftLog.committed {
		return false
	}
	if r.state != StateFollower {
		// Only a follower installs snapshots. A leader or candidate receiving
		// one at its own term means something is badly wrong; step down and
		// let the situation resolve through a normal election.
		r.logger.Logf("node %d: ignoring snapshot while %s", r.id, r.state)
		r.becomeFollower(r.term+1, None)
		return false
	}

	if r.raftLog.matchTerm(s.GetMetadata().GetIndex(), s.GetMetadata().GetTerm()) {
		// We already hold the entry the snapshot ends at, so our log is a
		// superset of it. Just fast-forward the commit index.
		r.raftLog.commitTo(s.GetMetadata().GetIndex())
		return false
	}

	r.logger.Logf("node %d: restoring snapshot at index %d term %d",
		r.id, s.GetMetadata().GetIndex(), s.GetMetadata().GetTerm())
	r.raftLog.restore(s)
	return true
}

// committedEntryInCurrentTerm reports whether the leader has committed at
// least one entry from its own term.
func (r *RaftNode) committedEntryInCurrentTerm() bool {
	return r.raftLog.zeroTermOnErrCompacted(r.raftLog.committed) == r.term
}

func (r *RaftNode) handleReadIndexRequest(m *pb.Message) {
	if r.quorum() == 1 {
		// In a single-node cluster the leader is by itself a quorum, so no
		// confirmation round is needed.
		r.deliverReadIndex(m, r.raftLog.committed)
		return
	}
	if !r.committedEntryInCurrentTerm() {
		// We do not yet know which entries from previous terms are committed,
		// so we cannot name a safe read index. Hold the request until our
		// no-op entry commits.
		r.pendingReadIndexMessages = append(r.pendingReadIndexMessages, m)
		return
	}
	r.readOnly.addRequest(r.raftLog.committed, m)
	r.readOnly.recvAck(r.id, m.Context)
	r.bcastHeartbeatWithCtx(m.Context)
}

func (r *RaftNode) releasePendingReadIndexMessages() {
	if len(r.pendingReadIndexMessages) == 0 || !r.committedEntryInCurrentTerm() {
		return
	}
	msgs := r.pendingReadIndexMessages
	r.pendingReadIndexMessages = nil
	for _, m := range msgs {
		r.handleReadIndexRequest(m)
	}
}

func (r *RaftNode) deliverReadIndex(m *pb.Message, index uint64) {
	if m.From == None || m.From == r.id {
		r.readStates = append(r.readStates, ReadState{Index: index, RequestCtx: m.Context})
		return
	}
	r.send(&pb.Message{
		To:      m.From,
		Type:    pb.MessageType_MESSAGE_TYPE_READ_INDEX_RESP,
		Index:   index,
		Context: m.Context,
	})
}

// HasReady reports whether there is any work for the driver to do.
func (r *RaftNode) HasReady() bool {
	if r.readyPending {
		return false
	}
	if !r.softState().equal(r.prevSoftSt) {
		return true
	}
	if !hardStateEqual(r.hardState(), r.prevHardSt) {
		return true
	}
	if len(r.msgs) > 0 || len(r.readStates) > 0 {
		return true
	}
	if len(r.raftLog.unstableEntries()) > 0 || r.raftLog.hasPendingSnapshot() {
		return true
	}
	return r.raftLog.hasNextEnts()
}

// Ready returns the work the driver must perform. It must be followed by a
// call to Advance with the same value before Ready is called again.
func (r *RaftNode) Ready() Ready {
	if r.readyPending {
		panic("raft: Ready called again before Advance")
	}

	rd := Ready{
		Entries:          r.raftLog.unstableEntries(),
		CommittedEntries: r.raftLog.nextEnts(),
		Messages:         r.msgs,
		ReadStates:       r.readStates,
	}
	if softSt := r.softState(); !softSt.equal(r.prevSoftSt) {
		st := softSt
		rd.SoftState = &st
	}
	if hardSt := r.hardState(); !hardStateEqual(hardSt, r.prevHardSt) {
		rd.HardState = hardSt
	}
	if r.raftLog.hasPendingSnapshot() {
		rd.Snapshot = r.raftLog.unstable.snapshot
	}

	r.msgs = nil
	r.readStates = nil
	r.readyPending = true
	return rd
}

// Advance tells the core that the given Ready has been fully processed.
func (r *RaftNode) Advance(rd Ready) {
	if !r.readyPending {
		panic("raft: Advance called without a preceding Ready")
	}
	r.readyPending = false

	if rd.SoftState != nil {
		r.prevSoftSt = *rd.SoftState
	}
	if rd.HardState != nil {
		r.prevHardSt = cloneHardState(rd.HardState)
	}
	if index := rd.appliedCursor(); index > 0 {
		r.raftLog.appliedTo(index)
	}
	if n := len(rd.Entries); n > 0 {
		last := rd.Entries[n-1]
		r.raftLog.stableTo(last.Index, last.Term)
	}
	if rd.Snapshot != nil {
		r.raftLog.stableSnapTo(rd.Snapshot.GetMetadata().GetIndex())
	}
}

// appliedCursor returns the highest index the state machine has consumed as a
// result of this Ready.
func (rd Ready) appliedCursor() uint64 {
	if n := len(rd.CommittedEntries); n > 0 {
		return rd.CommittedEntries[n-1].Index
	}
	if rd.Snapshot != nil {
		return rd.Snapshot.GetMetadata().GetIndex()
	}
	return 0
}

// Status returns a snapshot of the node's state for observability and tests.
func (r *RaftNode) Status() Status {
	s := Status{
		ID:        r.id,
		Term:      r.term,
		Vote:      r.vote,
		Lead:      r.lead,
		RaftState: r.state,
		Commit:    r.raftLog.committed,
		Applied:   r.raftLog.applied,
		LastIndex: r.raftLog.lastIndex(),
	}
	if r.state == StateLeader {
		s.Progress = make(map[uint64]Progress, len(r.prs))
		for id, pr := range r.prs {
			s.Progress[id] = *pr
		}
	}
	return s
}
