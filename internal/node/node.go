// Package node contains the driver that turns the pure Raft core into a
// running replica.
//
// The core decides what should happen; the driver makes it happen. On every
// tick and every incoming message it takes a Ready from the core and performs
// the four steps that Raft's safety argument depends on, in order: persist,
// send, apply, advance.
//
// The driver is deliberately synchronous and free of goroutines of its own.
// Production adds a ticker goroutine on top (Run); the deterministic simulator
// instead calls Tick and Recv itself, which is what makes whole-cluster runs
// reproducible.
package node

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jereenv/raftlet/internal/raft"
	"github.com/jereenv/raftlet/internal/wal"
	pb "github.com/jereenv/raftlet/proto/raftpb"
)

var (
	// ErrLeadershipLost means the node stopped being leader before the
	// proposal was known to be committed. The outcome is genuinely unknown:
	// the entry may or may not have made it. Clients recover by retrying with
	// the same request identity, which the state machine de-duplicates.
	ErrLeadershipLost = errors.New("node: leadership lost before the proposal committed")
	// ErrProposalSuperseded means a different entry was committed at the index
	// this proposal was assigned.
	ErrProposalSuperseded = errors.New("node: proposal was superseded at its log index")
	// ErrStopped means the node was shut down while the request was in flight.
	ErrStopped = errors.New("node: stopped")
)

// StateMachine is the application the log is replicated into.
//
// Apply must be a deterministic function of the sequence of entries it is
// given: every replica applies the same entries in the same order and must end
// up in the same state.
type StateMachine interface {
	// Apply executes one committed command and returns a result for the
	// client that proposed it.
	Apply(data []byte) (any, error)
	// Snapshot serializes the current state.
	Snapshot() ([]byte, error)
	// Restore replaces the current state with a snapshot.
	Restore(data []byte) error
}

// Transport delivers Raft messages to peers. Delivery is best effort: Raft
// tolerates loss, duplication and reordering, so an implementation may drop a
// message rather than block.
type Transport interface {
	Send(msgs []*pb.Message)
}

// DurableLog is the storage the driver writes to before acting on anything.
type DurableLog interface {
	// Save persists a HardState (when it changed) and log entries, returning
	// only once they are durable.
	Save(hs *pb.HardState, ents []*pb.Entry) error
	// SaveSnapshot persists a snapshot and releases the log it replaces.
	SaveSnapshot(snap *pb.Snapshot) error
	// Close releases the underlying resources.
	Close() error
}

// Config configures a Node.
type Config struct {
	ID    uint64
	Peers []uint64

	// Log is the durable store. Required.
	Log DurableLog
	// Recovered is the state replayed from Log at startup. Required, but its
	// fields may all be empty for a fresh node.
	Recovered *wal.State

	// FSM is the application state machine. Required.
	FSM StateMachine
	// Transport sends messages to peers. Required.
	Transport Transport

	ElectionTick  int
	HeartbeatTick int

	// SnapshotThreshold is how many entries may be applied beyond the last
	// snapshot before a new one is taken. Zero disables snapshotting.
	SnapshotThreshold uint64
	// SnapshotCatchUpEntries is how many entries are retained in the log after
	// a snapshot, so that a slightly lagging follower can still be caught up
	// with AppendEntries instead of a full snapshot transfer.
	SnapshotCatchUpEntries uint64

	MaxSizePerMsg            uint64
	MaxCommittedSizePerReady uint64

	PreVote     bool
	CheckQuorum bool

	Rand   raft.Rand
	Logger raft.Logger

	// OnApply, when set, is called after each committed entry is applied. It
	// exists so that a test harness can watch the applied stream and check
	// Raft's safety invariants; production leaves it nil.
	OnApply func(e *pb.Entry, result any)

	// OnSnapshotRestore, when set, is called after a snapshot replaces the
	// state machine's contents, with the index the snapshot covers.
	OnSnapshotRestore func(index uint64)
}

func (c *Config) withDefaults() {
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 1
	}
	if c.MaxSizePerMsg == 0 {
		c.MaxSizePerMsg = 1 << 20
	}
	if c.MaxCommittedSizePerReady == 0 {
		c.MaxCommittedSizePerReady = 4 << 20
	}
	if c.SnapshotCatchUpEntries == 0 {
		c.SnapshotCatchUpEntries = 64
	}
}

// Pending is a proposal that is waiting to be committed and applied.
type Pending struct {
	// Done receives exactly one Response.
	Done chan Response

	index uint64
	term  uint64
}

// Response is the outcome of a proposal.
type Response struct {
	Result any
	Err    error
}

func (p *Pending) resolve(r Response) {
	select {
	case p.Done <- r:
	default:
		// Done has a buffer of one and is written to exactly once, so this
		// only fires if the same proposal is resolved twice, which would be a
		// bug in the caller of resolve.
	}
}

// Read is a linearizable read in progress. Once Done is closed, reading the
// state machine directly is guaranteed to observe every write committed before
// the read was issued.
type Read struct {
	// Done is closed when the read may proceed, or when it has failed.
	Done chan struct{}

	id    string
	index uint64
	err   error
	// indexKnown records that the quorum round finished and index is set.
	indexKnown bool
	closed     bool
}

// Index is the log index the read must observe. It is valid once Done is
// closed and Err returns nil.
func (r *Read) Index() uint64 { return r.index }

// Err reports why the read failed, or nil if it succeeded.
func (r *Read) Err() error { return r.err }

func (r *Read) finish(err error) {
	if r.closed {
		return
	}
	r.err = err
	r.closed = true
	close(r.Done)
}

// Node is a running Raft replica: the core plus the storage, state machine and
// transport it drives.
type Node struct {
	id    uint64
	peers []uint64

	mu      sync.Mutex
	raft    *raft.RaftNode
	storage *raft.MemoryStorage
	log     DurableLog
	fsm     StateMachine
	tr      Transport
	logger  raft.Logger

	appliedIndex  uint64
	snapshotIndex uint64
	leader        uint64

	snapshotThreshold      uint64
	snapshotCatchUpEntries uint64

	onApply           func(e *pb.Entry, result any)
	onSnapshotRestore func(index uint64)

	pending map[uint64]*Pending
	reads   map[string]*Read
	// waitingReads are reads whose index is known but not yet applied.
	waitingReads []*Read
	readSeq      uint64

	stopped bool
}

// New builds a Node from recovered durable state.
func New(cfg Config) (*Node, error) {
	cfg.withDefaults()
	if cfg.Log == nil {
		return nil, errors.New("node: durable log is required")
	}
	if cfg.FSM == nil {
		return nil, errors.New("node: state machine is required")
	}
	if cfg.Transport == nil {
		return nil, errors.New("node: transport is required")
	}
	if cfg.Recovered == nil {
		return nil, errors.New("node: recovered state is required")
	}

	logger := cfg.Logger
	if logger == nil {
		logger = noopLogger{}
	}

	storage := raft.NewMemoryStorage()
	var applied uint64

	if snap := cfg.Recovered.Snapshot; snap != nil && snap.GetMetadata().GetIndex() > 0 {
		if err := storage.ApplySnapshot(snap); err != nil {
			return nil, fmt.Errorf("node: restore snapshot into storage: %w", err)
		}
		if err := cfg.FSM.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("node: restore snapshot into state machine: %w", err)
		}
		applied = snap.GetMetadata().GetIndex()
	}
	if len(cfg.Recovered.Entries) > 0 {
		if err := storage.Append(cfg.Recovered.Entries); err != nil {
			return nil, fmt.Errorf("node: replay entries into storage: %w", err)
		}
	}
	if hs := cfg.Recovered.HardState; hs != nil {
		storage.SetHardState(hs)
	}

	core, err := raft.NewRaftNode(raft.Config{
		ID:                       cfg.ID,
		Peers:                    cfg.Peers,
		ElectionTick:             cfg.ElectionTick,
		HeartbeatTick:            cfg.HeartbeatTick,
		Storage:                  storage,
		Applied:                  applied,
		MaxSizePerMsg:            cfg.MaxSizePerMsg,
		MaxCommittedSizePerReady: cfg.MaxCommittedSizePerReady,
		PreVote:                  cfg.PreVote,
		CheckQuorum:              cfg.CheckQuorum,
		Rand:                     cfg.Rand,
		Logger:                   cfg.Logger,
	})
	if err != nil {
		return nil, err
	}

	return &Node{
		id:                     cfg.ID,
		peers:                  append([]uint64(nil), cfg.Peers...),
		raft:                   core,
		storage:                storage,
		log:                    cfg.Log,
		fsm:                    cfg.FSM,
		tr:                     cfg.Transport,
		logger:                 logger,
		appliedIndex:           applied,
		snapshotIndex:          applied,
		snapshotThreshold:      cfg.SnapshotThreshold,
		snapshotCatchUpEntries: cfg.SnapshotCatchUpEntries,
		onApply:                cfg.OnApply,
		onSnapshotRestore:      cfg.OnSnapshotRestore,
		pending:                make(map[uint64]*Pending),
		reads:                  make(map[string]*Read),
	}, nil
}

type noopLogger struct{}

func (noopLogger) Logf(string, ...any) {}

// ID returns the node's identifier.
func (n *Node) ID() uint64 { return n.id }

// Tick advances the core's logical clock by one and processes the result.
func (n *Node) Tick() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	n.raft.Tick()
	return n.processReady()
}

// Recv feeds a message received from a peer into the core.
func (n *Node) Recv(m *pb.Message) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	if err := n.raft.Step(m); err != nil {
		// A malformed message from a peer must not take the node down.
		n.logger.Logf("node %d: dropping message: %v", n.id, err)
		return nil
	}
	return n.processReady()
}

// Campaign forces an election. It exists for tests and for the simulator.
func (n *Node) Campaign() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	n.raft.Campaign()
	return n.processReady()
}

// Propose submits a command. The returned Pending resolves once the command
// has been applied, or once the node learns it cannot be.
func (n *Node) Propose(data []byte) (*Pending, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}

	index, term, err := n.raft.Propose(data)
	if err != nil {
		return nil, err
	}
	p := &Pending{Done: make(chan Response, 1), index: index, term: term}
	if old, ok := n.pending[index]; ok {
		// A previous proposal was assigned this index and then lost, which can
		// happen if this node regained leadership after a partition.
		old.resolve(Response{Err: ErrProposalSuperseded})
	}
	n.pending[index] = p

	if err := n.processReady(); err != nil {
		delete(n.pending, index)
		return nil, err
	}
	return p, nil
}

// StartRead begins a linearizable read.
//
// It does not read anything itself: it establishes the log index at which the
// read must be served. See DESIGN.md for why simply reading the leader's local
// state is not linearizable.
func (n *Node) StartRead() (*Read, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}

	n.readSeq++
	// The identifier must be unique across the cluster, because a follower's
	// request is answered by the leader and comes back tagged with it.
	id := make([]byte, 16)
	binary.BigEndian.PutUint64(id[0:8], n.id)
	binary.BigEndian.PutUint64(id[8:16], n.readSeq)

	if err := n.raft.ReadIndex(id); err != nil {
		return nil, err
	}
	rd := &Read{Done: make(chan struct{}), id: string(id)}
	n.reads[rd.id] = rd

	if err := n.processReady(); err != nil {
		delete(n.reads, rd.id)
		return nil, err
	}
	return rd, nil
}

// LinearizableRead performs a read barrier and blocks until it is safe to read
// the state machine, or until ctx expires.
func (n *Node) LinearizableRead(ctx context.Context) error {
	rd, err := n.StartRead()
	if err != nil {
		return err
	}
	select {
	case <-rd.Done:
		return rd.Err()
	case <-ctx.Done():
		n.mu.Lock()
		n.forgetRead(rd)
		n.mu.Unlock()
		return ctx.Err()
	}
}

// Status returns the core's current state.
func (n *Node) Status() raft.Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.raft.Status()
}

// Leader returns the id of the leader this node currently believes in, or
// raft.None if there is no known leader.
func (n *Node) Leader() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.raft.Status().Lead
}

// AppliedIndex returns the highest log index applied to the state machine.
func (n *Node) AppliedIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.appliedIndex
}

// Run drives the node's logical clock until ctx is cancelled. Each tick
// interval advances the core by one tick.
func (n *Node) Run(ctx context.Context, tickInterval time.Duration) error {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := n.Tick(); err != nil {
				if errors.Is(err, ErrStopped) {
					return nil
				}
				return err
			}
		}
	}
}

// Stop shuts the node down, failing every in-flight request.
func (n *Node) Stop() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil
	}
	n.stopped = true
	n.failAllPending(ErrStopped)
	n.failAllReads(ErrStopped)
	return n.log.Close()
}

// processReady performs one round of the driver loop. The caller must hold
// n.mu.
func (n *Node) processReady() error {
	for n.raft.HasReady() {
		rd := n.raft.Ready()

		// Step 1: make everything durable before it is acted on. A vote or an
		// accepted AppendEntries that is announced but not persisted would be
		// forgotten by a crash, and Raft's safety argument assumes it is not.
		if rd.Snapshot != nil {
			if err := n.log.SaveSnapshot(rd.Snapshot); err != nil {
				return err
			}
			if err := n.storage.ApplySnapshot(rd.Snapshot); err != nil &&
				!errors.Is(err, raft.ErrSnapshotOutOfDate) {
				return fmt.Errorf("node: apply snapshot to storage: %w", err)
			}
		}
		if err := n.log.Save(rd.HardState, rd.Entries); err != nil {
			return err
		}
		if len(rd.Entries) > 0 {
			if err := n.storage.Append(rd.Entries); err != nil {
				return fmt.Errorf("node: append entries to storage: %w", err)
			}
		}

		// Step 2: install a snapshot into the state machine, replacing the log
		// prefix it covers.
		if rd.Snapshot != nil {
			if err := n.fsm.Restore(rd.Snapshot.Data); err != nil {
				return fmt.Errorf("node: restore snapshot into state machine: %w", err)
			}
			n.appliedIndex = rd.Snapshot.GetMetadata().GetIndex()
			n.snapshotIndex = n.appliedIndex
			// Anything we had proposed below this point is unrecoverable: the
			// snapshot came from a leader whose log we are adopting wholesale.
			n.failPendingUpTo(n.appliedIndex, ErrProposalSuperseded)
			if n.onSnapshotRestore != nil {
				n.onSnapshotRestore(n.appliedIndex)
			}
		}

		// Step 3: send. Safe now that everything this depends on is durable.
		if len(rd.Messages) > 0 {
			n.tr.Send(rd.Messages)
		}

		// Step 4: apply committed entries.
		for _, e := range rd.CommittedEntries {
			if err := n.applyEntry(e); err != nil {
				return err
			}
		}

		// Step 5: release reads whose quorum round completed.
		for _, rs := range rd.ReadStates {
			n.recordReadIndex(rs)
		}
		n.releaseReads()

		if rd.SoftState != nil {
			n.handleSoftState(*rd.SoftState)
		}

		n.raft.Advance(rd)

		if err := n.maybeSnapshot(); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) applyEntry(e *pb.Entry) error {
	if e.Index <= n.appliedIndex {
		// Already applied; this can happen after a snapshot install.
		return nil
	}
	// Any proposal below this index that we never saw committed is lost.
	n.failPendingUpTo(e.Index-1, ErrProposalSuperseded)

	var (
		result any
		err    error
	)
	if e.Type == pb.EntryType_ENTRY_TYPE_NORMAL && len(e.Data) > 0 {
		result, err = n.fsm.Apply(e.Data)
		if err != nil {
			// A command the state machine cannot apply would diverge replicas
			// if some applied it and others did not, so this is fatal.
			return fmt.Errorf("node: apply entry %d: %w", e.Index, err)
		}
	}
	n.appliedIndex = e.Index
	if n.onApply != nil {
		n.onApply(e, result)
	}

	if p, ok := n.pending[e.Index]; ok {
		delete(n.pending, e.Index)
		if p.term == e.Term {
			p.resolve(Response{Result: result})
		} else {
			// A different leader committed a different entry at our index.
			p.resolve(Response{Err: ErrProposalSuperseded})
		}
	}
	return nil
}

func (n *Node) recordReadIndex(rs raft.ReadState) {
	rd, ok := n.reads[string(rs.RequestCtx)]
	if !ok {
		// The requester gave up, or this is a stale response.
		return
	}
	rd.index = rs.Index
	rd.indexKnown = true
	delete(n.reads, rd.id)
	n.waitingReads = append(n.waitingReads, rd)
}

// releaseReads completes every read whose index the state machine has reached.
func (n *Node) releaseReads() {
	if len(n.waitingReads) == 0 {
		return
	}
	remaining := n.waitingReads[:0]
	for _, rd := range n.waitingReads {
		if rd.index <= n.appliedIndex {
			rd.finish(nil)
			continue
		}
		remaining = append(remaining, rd)
	}
	n.waitingReads = remaining
}

func (n *Node) handleSoftState(ss raft.SoftState) {
	if ss.Lead == n.leader {
		return
	}
	n.leader = ss.Lead
	// Leadership moved. Proposals we were waiting on may or may not have made
	// it, and reads we forwarded may never be answered, so fail both rather
	// than let a client block until its deadline.
	n.failAllPending(ErrLeadershipLost)
	n.failAllReads(ErrLeadershipLost)
}

func (n *Node) failPendingUpTo(index uint64, err error) {
	for i, p := range n.pending {
		if i <= index {
			delete(n.pending, i)
			p.resolve(Response{Err: err})
		}
	}
}

func (n *Node) failAllPending(err error) {
	for i, p := range n.pending {
		delete(n.pending, i)
		p.resolve(Response{Err: err})
	}
}

// forgetRead drops an abandoned read. It has to check both places a read can
// live: one waiting for its quorum round, the other waiting for the state
// machine to catch up to the index that round established.
func (n *Node) forgetRead(rd *Read) {
	delete(n.reads, rd.id)
	for i, waiting := range n.waitingReads {
		if waiting != rd {
			continue
		}
		n.waitingReads = append(n.waitingReads[:i], n.waitingReads[i+1:]...)
		break
	}
}

func (n *Node) failAllReads(err error) {
	for id, rd := range n.reads {
		delete(n.reads, id)
		rd.finish(err)
	}
	for _, rd := range n.waitingReads {
		rd.finish(err)
	}
	n.waitingReads = nil
}

// maybeSnapshot compacts the log once enough entries have been applied since
// the last snapshot.
func (n *Node) maybeSnapshot() error {
	if n.snapshotThreshold == 0 || n.appliedIndex < n.snapshotIndex+n.snapshotThreshold {
		return nil
	}

	data, err := n.fsm.Snapshot()
	if err != nil {
		return fmt.Errorf("node: take state machine snapshot: %w", err)
	}
	snap, err := n.storage.CreateSnapshot(n.appliedIndex, n.peers, data)
	if err != nil {
		if errors.Is(err, raft.ErrSnapshotOutOfDate) {
			return nil
		}
		return fmt.Errorf("node: create snapshot: %w", err)
	}
	if err := n.log.SaveSnapshot(snap); err != nil {
		return err
	}

	// Keep a tail of entries so a slightly lagging follower can still be
	// caught up by AppendEntries rather than a full snapshot transfer.
	if n.appliedIndex > n.snapshotCatchUpEntries {
		compactIndex := n.appliedIndex - n.snapshotCatchUpEntries
		if err := n.storage.Compact(compactIndex); err != nil && !errors.Is(err, raft.ErrCompacted) {
			return fmt.Errorf("node: compact log: %w", err)
		}
	}

	n.snapshotIndex = n.appliedIndex
	n.logger.Logf("node %d: snapshotted at index %d", n.id, n.appliedIndex)
	return nil
}
